package chat.worker;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Path;
import java.util.Properties;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.TopologyTestDriver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;

class ModerationTopologyTest {

    private static final WorkerTopics TOPICS = new WorkerTopics("messages", "blocks", "rules", "filtered");
    private static final String PAIR = "[\"bob\",\"alice\"]";
    private static final String MESSAGE = """
            {"recipient_id":"bob","user_id":"alice","message":"SPAM, spammer!",
             "censorship_version":99,"extra":{"count":9007199254740993,"ratio":0.12345678912345678901}}
            """;

    @TempDir
    Path stateDirectory;
    private TopologyTestDriver driver;
    private TestInputTopic<String, String> messages;
    private TestInputTopic<String, String> blocks;
    private TestInputTopic<String, String> rules;
    private TestOutputTopic<String, String> filtered;

    @BeforeEach
    void startTopology() {
        var settings = new Properties();
        settings.put(StreamsConfig.APPLICATION_ID_CONFIG, "worker-test");
        settings.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        settings.put(StreamsConfig.STATE_DIR_CONFIG, stateDirectory.toString());
        settings.put(StreamsConfig.STATESTORE_CACHE_MAX_BYTES_CONFIG, 0);
        settings.put(StreamsConfig.TOPOLOGY_OPTIMIZATION_CONFIG, StreamsConfig.REUSE_KTABLE_SOURCE_TOPICS);
        var builder = new StreamsBuilder();
        new ModerationTopology().moderatedMessages(builder, TOPICS);
        driver = new TopologyTestDriver(builder.build(settings), settings);
        var strings = Serdes.String();
        messages = driver.createInputTopic(TOPICS.messages(), strings.serializer(), strings.serializer());
        blocks = driver.createInputTopic(TOPICS.blockedUsers(), strings.serializer(), strings.serializer());
        rules = driver.createInputTopic(TOPICS.censorshipRules(), strings.serializer(), strings.serializer());
        filtered = driver.createOutputTopic(TOPICS.filteredMessages(), strings.deserializer(), strings.deserializer());
    }

    @AfterEach
    void closeTopology() {
        driver.close();
    }

    @Test
    void censorsWholeWordsAndKeepsOtherFields() {
        rules.pipeInput("dictionary", """
                {"version":7,"words":["spam"]}
                """);
        messages.pipeInput(PAIR, MESSAGE);

        var output = filtered.readKeyValue();
        assertThat(output.key).isEqualTo("bob");
        assertThat(ModerationJson.parse(output.value)).isEqualTo(ModerationJson.parse("""
                {"recipient_id":"bob","user_id":"alice","message":"***, spammer!",
                 "censorship_version":7,"extra":{"count":9007199254740993,"ratio":0.12345678912345678901}}
                """));
        assertThat(filtered.isEmpty()).isTrue();
    }

    @Test
    void keepsBlockListsIndependentAndAppliesUnblock() {
        rules.pipeInput("dictionary", "{\"version\":1,\"words\":[]}");
        blocks.pipeInput(PAIR, "{\"is_blocked\":true}");
        messages.pipeInput(PAIR, MESSAGE);
        assertThat(filtered.isEmpty()).isTrue();

        messages.pipeInput("[\"carol\",\"alice\"]", MESSAGE.replace("bob", "carol"));
        assertThat(filtered.readKeyValue().key).isEqualTo("carol");

        blocks.pipeInput(PAIR, "{\"is_blocked\":false}");
        messages.pipeInput(PAIR, MESSAGE);
        assertThat(ModerationJson.parse(filtered.readValue()).get("message").asString()).isEqualTo("SPAM, spammer!");
    }

    @Test
    void dictionaryMustInitiallyExistUnderItsFixedKey() {
        rules.pipeInput("other", "{\"version\":3,\"words\":[]}");
        messages.pipeInput(PAIR, MESSAGE);
        assertThat(filtered.isEmpty()).isTrue();
    }

    @ParameterizedTest
    @NullAndEmptySource
    @ValueSource(strings = {"bad json", "{\"version\":0,\"words\":[]}", "{\"version\":1.0,\"words\":[]}",
            "{\"version\":3,\"words\":[\"two words\"]}", "{\"version\":3,\"words\":[],\"words\":[\"ok\"]}",
            "{\"version\":3,\"words\":[\"\\uD800\"]}"})
    void badDictionaryReplacesOldRulesAndAValidUpdateRestoresOutput(String badSnapshot) {
        rules.pipeInput("dictionary", "{\"version\":5,\"words\":[\"spam\"]}");
        messages.pipeInput(PAIR, MESSAGE);
        assertThat(ModerationJson.parse(filtered.readValue()).get("message").asString()).isEqualTo("***, spammer!");

        rules.pipeInput("dictionary", badSnapshot);
        messages.pipeInput(PAIR, MESSAGE);
        assertThat(filtered.isEmpty()).isTrue();

        rules.pipeInput("dictionary", "{\"version\":6,\"words\":[]}");
        messages.pipeInput(PAIR, MESSAGE);
        var resumed = ModerationJson.parse(filtered.readValue());
        assertThat(resumed.get("message").asString()).isEqualTo("SPAM, spammer!");
        assertThat(resumed.get("censorship_version").asInt()).isEqualTo(6);
    }

    @Test
    void acceptsDotnetKeyBytesAndMatchesUnicodeWordsByCodePoint() {
        String rawKey = "[\"\\u0411\\u043E\\u0431\\u002B\\uD83D\\uDE00\",\"\\u003CA\\u003E\\u0022\\u0027\\u0060\\u0026\"]";
        String message = """
                {"recipient_id":"Боб+😀","user_id":"<A>\\\"'`&","message":"𐐨, Е́Ж! spam / ſpam / σ ς / I ı İ"}
                """;
        rules.pipeInput("dictionary", "{\"version\":4,\"words\":[\" 𐐀 \",\"е́ж\",\"spam\",\"Σ\",\"i\"]}");
        messages.pipeInput(rawKey, message);

        var output = filtered.readKeyValue();
        assertThat(output.key).isEqualTo("Боб+😀");
        assertThat(ModerationJson.parse(output.value).get("message").asString())
                .isEqualTo("***, ***! *** / ſpam / *** *** / *** ı İ");
    }

    @Test
    void dropsRecordsWithMismatchedKeysOrInvalidJson() {
        rules.pipeInput("dictionary", "{\"version\":1,\"words\":[]}");
        messages.pipeInput("[\"alice\",\"bob\"]", MESSAGE);
        messages.pipeInput("[\"bob\", \"alice\"]", MESSAGE);
        messages.pipeInput("[\"\\u0062ob\",\"alice\"]", MESSAGE);
        messages.pipeInput(PAIR, MESSAGE.replace("\"message\":", "\"message\":false,\"message\":"));
        messages.pipeInput(PAIR, MESSAGE.replace("SPAM", "\\uD800"));
        messages.pipeInput(PAIR, MESSAGE + " []");
        var raw = driver.createInputTopic(TOPICS.messages(), Serdes.String().serializer(), Serdes.ByteArray().serializer());
        assertThat(filtered.isEmpty()).isTrue();
        raw.pipeInput(PAIR, MESSAGE.getBytes(UTF_8));
        assertThat(filtered.readKeyValue().key).isEqualTo("bob");
        raw.pipeInput(PAIR, new byte[]{(byte) 0xC0, (byte) 0xAF});
        assertThat(filtered.isEmpty()).isTrue();
    }
}
