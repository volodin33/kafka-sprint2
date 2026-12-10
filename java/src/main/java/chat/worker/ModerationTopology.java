package chat.worker;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.Stores;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafkaStreams;
import org.springframework.kafka.config.StreamsBuilderFactoryBeanConfigurer;

@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(WorkerTopics.class)
@EnableKafkaStreams
class ModerationTopology {

    static final String BLOCK_STORE = "blocked-users-store";
    static final String DICTIONARY_KEY = "dictionary";

    @Bean
    KStream<String, byte[]> moderatedMessages(StreamsBuilder builder, WorkerTopics topics) {
        var text = Serdes.String();
        var bytes = Serdes.ByteArray();
        var blockStates = ModerationJson.blockStateSerde();

        var blocks = builder.table(topics.blockedUsers(), Consumed.with(text, blockStates),
                Materialized.<String, Boolean>as(Stores.persistentKeyValueStore(BLOCK_STORE))
                        .withKeySerde(text).withValueSerde(blockStates));
        var rules = builder.globalTable(topics.censorshipRules(), Consumed.with(text, bytes),
                Materialized.<String, byte[], KeyValueStore<Bytes, byte[]>>as("censorship-rules-store"));

        var moderated = builder.stream(topics.messages(), Consumed.with(text, bytes))
                .mapValues(ModerationJson::parseMessage)
                .filter((key, message) -> message != null)
                .leftJoin(blocks, (message, blocked) -> Boolean.TRUE.equals(blocked) ? null : message)
                .filter((key, message) -> message != null)
                .join(rules, (key, message) -> DICTIONARY_KEY, ModerationJson::applyCensorship)
                .filter((key, message) -> message != null)
                .selectKey((key, message) -> message.recipient())
                .mapValues(ModerationJson.ModeratedMessage::payload);

        moderated.to(topics.filteredMessages(), Produced.with(text, bytes));
        return moderated;
    }

    @Bean
    StreamsBuilderFactoryBeanConfigurer streamsLifecycle(ConfigurableApplicationContext context) {
        return factory -> {
            factory.setLeaveGroupOnClose(true);
            factory.setStateListener((current, previous) -> {
                if (current == KafkaStreams.State.ERROR) {
                    // Spring closes Kafka Streams during shutdown. Leave the Kafka callback before closing the context.
                    Thread.ofPlatform().name("worker-error-shutdown").start(() ->
                            System.exit(SpringApplication.exit(context, () -> 1)));
                }
            });
        };
    }
}
