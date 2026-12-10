package chat.worker;

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;

import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import tools.jackson.core.JacksonException;
import tools.jackson.core.StreamReadFeature;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

final class ModerationJson {

    private static final JsonMapper JSON = JsonMapper.builder()
            .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS, DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
            .build();

    private ModerationJson() {
    }

    static JsonNode parse(String json) {
        if (json == null || json.isEmpty()) {
            return null;
        }
        try {
            JsonNode node = JSON.readTree(json);
            return node != null && hasValidUnicode(node) ? node : null;
        } catch (JacksonException ex) {
            return null;
        }
    }

    static JsonNode parse(byte[] utf8) {
        if (utf8 == null) {
            return null;
        }
        try {
            return parse(StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(utf8)).toString());
        } catch (CharacterCodingException ex) {
            return null;
        }
    }

    static ChatMessage parseMessage(String key, byte[] value) {
        ChatKey pair = ChatKey.parse(key);
        if (pair == null || !(parse(value) instanceof ObjectNode json)) {
            return null;
        }
        if (!pair.recipient().equals(text(json.get("recipient_id")))
                || !pair.sender().equals(text(json.get("user_id"))) || text(json.get("message")) == null) {
            return null;
        }
        return new ChatMessage(pair.recipient(), json);
    }

    static ModeratedMessage applyCensorship(ChatMessage message, byte[] snapshot) {
        CensorshipRules rules = CensorshipRules.parse(snapshot);
        if (rules == null) {
            return null;
        }
        ObjectNode json = message.json();
        json.put("message", rules.censor(json.get("message").asString()));
        json.put("censorship_version", rules.version());
        return new ModeratedMessage(message.recipient(), JSON.writeValueAsBytes(json));
    }

    static Serde<Boolean> blockStateSerde() {
        return Serdes.serdeFrom(
                (topic, value) -> value == null ? null : JSON.writeValueAsBytes(JSON.createObjectNode().put("is_blocked", value)),
                (topic, data) -> {
                    if (data == null) {
                        return null;
                    }
                    JsonNode node = parse(data);
                    JsonNode blocked = node == null ? null : node.get("is_blocked");
                    if (blocked == null || !blocked.isBoolean()) {
                        throw new SerializationException("Invalid is_blocked value in block state");
                    }
                    return blocked.asBoolean();
                });
    }

    private static String text(JsonNode node) {
        return node != null && node.isString() ? node.asString() : null;
    }

    private static boolean hasValidUnicode(JsonNode node) {
        if (node.isString()) {
            return isScalarString(node.asString());
        }
        if (node.isObject()) {
            return node.properties().stream().allMatch(property ->
                    isScalarString(property.getKey()) && hasValidUnicode(property.getValue()));
        }
        if (node.isArray()) {
            for (JsonNode child : node) {
                if (!hasValidUnicode(child)) {
                    return false;
                }
            }
        }
        return true;
    }

    private static boolean isScalarString(String value) {
        return value.codePoints().noneMatch(cp -> cp >= Character.MIN_SURROGATE && cp <= Character.MAX_SURROGATE);
    }

    record ChatMessage(String recipient, ObjectNode json) {
    }

    record ModeratedMessage(String recipient, byte[] payload) {
    }
}
