package chat.worker;

import java.util.HexFormat;

import tools.jackson.databind.JsonNode;

record ChatKey(String recipient, String sender) {

    private static final HexFormat HEX = HexFormat.of().withUpperCase();

    static ChatKey parse(String rawKey) {
        JsonNode key = ModerationJson.parse(rawKey);
        if (key == null || !key.isArray() || key.size() != 2
                || !key.get(0).isString() || !key.get(1).isString()) {
            return null;
        }

        String recipient = key.get(0).asString();
        String sender = key.get(1).asString();
        if (isBlank(recipient) || isBlank(sender) || recipient.indexOf('\uFFFD') >= 0 || sender.indexOf('\uFFFD') >= 0) {
            return null;
        }

        // .NET's default JSON encoder defines the key bytes used by both producer topics.
        String canonical = "[" + escapeId(recipient) + "," + escapeId(sender) + "]";
        return canonical.equals(rawKey) ? new ChatKey(recipient, sender) : null;
    }

    static boolean isBlank(String value) {
        return value.codePoints().allMatch(ChatKey::isWhitespace);
    }

    static boolean isWhitespace(int codePoint) {
        return Character.isSpaceChar(codePoint) || codePoint == 0x85 || (codePoint >= '\t' && codePoint <= '\r');
    }

    private static String escapeId(String id) {
        var escaped = new StringBuilder(id.length() + 2).append('"');
        for (int index = 0; index < id.length(); index++) {
            char character = id.charAt(index);
            switch (character) {
                case '\\' -> escaped.append("\\\\");
                case '\b' -> escaped.append("\\b");
                case '\t' -> escaped.append("\\t");
                case '\n' -> escaped.append("\\n");
                case '\f' -> escaped.append("\\f");
                case '\r' -> escaped.append("\\r");
                default -> {
                    if (character < ' ' || character > '~' || "\"&'+<>`".indexOf(character) >= 0) {
                        escaped.append("\\u").append(HEX.toHexDigits(character));
                    } else {
                        escaped.append(character);
                    }
                }
            }
        }
        return escaped.append('"').toString();
    }
}
