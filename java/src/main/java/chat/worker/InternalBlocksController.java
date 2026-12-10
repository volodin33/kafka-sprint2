package chat.worker;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import com.fasterxml.jackson.annotation.JsonProperty;
import jakarta.servlet.http.HttpServletRequest;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StoreQueryParameters;
import org.apache.kafka.streams.errors.InvalidStateStoreException;
import org.apache.kafka.streams.state.QueryableStoreTypes;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.config.StreamsBuilderFactoryBean;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
class InternalBlocksController {

    private static final Logger LOGGER = LoggerFactory.getLogger(InternalBlocksController.class);
    private static final MediaType JSON_UTF8 = new MediaType(MediaType.APPLICATION_JSON, StandardCharsets.UTF_8);
    private static final int MAX_RECIPIENT_LENGTH = 1024;

    private final StreamsBuilderFactoryBean streamsFactory;

    InternalBlocksController(StreamsBuilderFactoryBean streamsFactory) {
        this.streamsFactory = streamsFactory;
    }

    @GetMapping("/internal/blocks")
    ResponseEntity<?> getBlocks(HttpServletRequest request) {
        var values = request.getParameterMap().entrySet().stream()
                .filter(parameter -> parameter.getKey().equalsIgnoreCase("recipient_id"))
                .flatMap(parameter -> Arrays.stream(parameter.getValue()))
                .toList();
        if (values.isEmpty()) {
            return error(HttpStatus.BAD_REQUEST, "recipient_id is required");
        }
        if (values.size() != 1) {
            return error(HttpStatus.BAD_REQUEST, "recipient_id must be provided exactly once");
        }
        String recipient = values.getFirst();
        if (ChatKey.isBlank(recipient)) {
            return error(HttpStatus.BAD_REQUEST, "recipient_id must not be empty");
        }
        if (recipient.length() > MAX_RECIPIENT_LENGTH) {
            return error(HttpStatus.BAD_REQUEST, "recipient_id exceeds 1024 characters");
        }

        return readBlocks(recipient);
    }

    private ResponseEntity<?> readBlocks(String recipient) {
        KafkaStreams streams = streamsFactory.getKafkaStreams();
        if (streams == null || streams.state() != KafkaStreams.State.RUNNING) {
            return storeUnavailable();
        }
        try {
            var store = streams.store(StoreQueryParameters.fromNameAndType(
                    ModerationTopology.BLOCK_STORE, QueryableStoreTypes.<String, Boolean>keyValueStore()));
            var senders = new ArrayList<String>();
            try (var entries = store.all()) {
                while (entries.hasNext()) {
                    var entry = entries.next();
                    if (Boolean.TRUE.equals(entry.value)) {
                        ChatKey pair = ChatKey.parse(entry.key);
                        if (pair != null && recipient.equals(pair.recipient())) {
                            senders.add(pair.sender());
                        }
                    }
                }
            }
            if (streams.state() != KafkaStreams.State.RUNNING) {
                return storeUnavailable();
            }
            senders.sort(String::compareTo);
            return ResponseEntity.ok().contentType(JSON_UTF8).body(new BlockedSenders(senders));
        } catch (InvalidStateStoreException ex) {
            return storeUnavailable();
        } catch (IllegalStateException ex) {
            if (streams.state() != KafkaStreams.State.RUNNING) {
                return storeUnavailable();
            }
            throw ex;
        }
    }

    @ExceptionHandler(Exception.class)
    ResponseEntity<ErrorResponse> unexpectedError(Exception exception) {
        LOGGER.error("Could not read the blocks store", exception);
        return error(HttpStatus.INTERNAL_SERVER_ERROR, "internal error");
    }

    private static ResponseEntity<ErrorResponse> storeUnavailable() {
        return error(HttpStatus.SERVICE_UNAVAILABLE, "blocks store is not available");
    }

    private static ResponseEntity<ErrorResponse> error(HttpStatus status, String reason) {
        return ResponseEntity.status(status).contentType(JSON_UTF8).body(new ErrorResponse(reason));
    }

    record BlockedSenders(@JsonProperty("blocked_sender_ids") List<String> blockedSenderIds) {
    }

    record ErrorResponse(String error) {
    }
}
