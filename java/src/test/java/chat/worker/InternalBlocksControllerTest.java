package chat.worker;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.util.List;

import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.errors.InvalidStateStoreException;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.ReadOnlyKeyValueStore;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.config.StreamsBuilderFactoryBean;
import org.springframework.test.web.servlet.MockMvc;

@WebMvcTest(InternalBlocksController.class)
class InternalBlocksControllerTest {

    private static final String PATH = "/internal/blocks";
    private static final String JSON_UTF8 = "application/json;charset=UTF-8";

    @Autowired
    private MockMvc mvc;

    @Autowired
    private StreamsBuilderFactoryBean factory;

    @BeforeEach
    void resetFactory() {
        reset(factory);
    }

    @Test
    void returnsSortedActiveSendersForOnlyTheRequestedRecipientInUtf8() throws Exception {
        var store = stubStore();
        var values = List.of(KeyValue.pair("[\"bob\",\"z\"]", true),
                KeyValue.pair("[\"bob\",\"a\"]", true), KeyValue.pair("[\"bob\",\"previous\"]", false),
                KeyValue.pair("[\"carol\",\"a\"]", true),
                KeyValue.pair("[\"bob\",\"\\u0411\"]", true)).iterator();
        KeyValueIterator<String, Boolean> entries = entries();
        when(store.all()).thenReturn(entries);
        when(entries.hasNext()).thenAnswer(invocation -> values.hasNext());
        when(entries.next()).thenAnswer(invocation -> values.next());

        mvc.perform(get(PATH).param("recipient_id", "bob").header("Accept", "text/plain")
                        .header("Accept-Charset", "utf-16"))
                .andExpect(status().isOk()).andExpect(content().contentType(JSON_UTF8))
                .andExpect(content().json("{\"blocked_sender_ids\":[\"a\",\"z\",\"Б\"]}"));
        verify(entries).close();
    }

    @Test
    void distinguishesSuccessfulEmptyStateFromRestoringState() throws Exception {
        mvc.perform(get(PATH).param("recipient_id", "bob"))
                .andExpect(status().isServiceUnavailable())
                .andExpect(content().json("{\"error\":\"blocks store is not available\"}"));

        var store = stubStore();
        when(store.all()).thenReturn(entries());
        mvc.perform(get(PATH).param("recipient_id", "bob"))
                .andExpect(status().isOk()).andExpect(content().json("{\"blocked_sender_ids\":[]}"));
    }

    @Test
    void discardsPartialResultsAndClosesIteratorIfStateBecomesUnavailable() throws Exception {
        var store = stubStore();
        KeyValueIterator<String, Boolean> entries = entries();
        when(store.all()).thenReturn(entries);
        when(entries.hasNext()).thenReturn(true).thenThrow(new InvalidStateStoreException("rebalance"));
        when(entries.next()).thenReturn(KeyValue.pair("[\"bob\",\"alice\"]", true));
        mvc.perform(get(PATH).param("recipient_id", "bob"))
                .andExpect(status().isServiceUnavailable())
                .andExpect(content().json("{\"error\":\"blocks store is not available\"}"));
        verify(entries).close();
    }

    @Test
    void reportsExactBadRequestMessages() throws Exception {
        mvc.perform(get(PATH).param("recipient_id[0]", "bob"))
                .andExpect(status().isBadRequest()).andExpect(content().json("{\"error\":\"recipient_id is required\"}"));
        mvc.perform(get(PATH).param("recipient_id", "bob").param("RECIPIENT_ID", "other"))
                .andExpect(status().isBadRequest())
                .andExpect(content().json("{\"error\":\"recipient_id must be provided exactly once\"}"));
        mvc.perform(get(PATH).param("recipient_id", " \u0085"))
                .andExpect(status().isBadRequest()).andExpect(content().json("{\"error\":\"recipient_id must not be empty\"}"));
        mvc.perform(get(PATH).param("recipient_id", "x".repeat(1025)))
                .andExpect(status().isBadRequest()).andExpect(content().json("{\"error\":\"recipient_id exceeds 1024 characters\"}"));
    }

    private ReadOnlyKeyValueStore<String, Boolean> stubStore() {
        var streams = mock(KafkaStreams.class);
        when(factory.getKafkaStreams()).thenReturn(streams);
        when(streams.state()).thenReturn(KafkaStreams.State.RUNNING);
        @SuppressWarnings("unchecked")
        ReadOnlyKeyValueStore<String, Boolean> store = mock(ReadOnlyKeyValueStore.class);
        when(streams.<ReadOnlyKeyValueStore<String, Boolean>>store(any())).thenReturn(store);
        return store;
    }

    @SuppressWarnings("unchecked")
    private static KeyValueIterator<String, Boolean> entries() {
        return mock(KeyValueIterator.class);
    }

    @TestConfiguration(proxyBeanMethods = false)
    static class KafkaFactoryTestConfig {

        @Bean
        StreamsBuilderFactoryBean streamsFactory() {
            return mock(StreamsBuilderFactoryBean.class);
        }
    }
}
