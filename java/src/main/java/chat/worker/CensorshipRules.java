package chat.worker;

import java.util.HashSet;
import java.util.Set;
import java.util.regex.Pattern;

import tools.jackson.databind.JsonNode;

record CensorshipRules(int version, Set<String> words) {

    private static final Pattern WORD = Pattern.compile("[\\p{L}\\p{Nd}][\\p{L}\\p{Nd}\\p{M}]*");

    static CensorshipRules parse(byte[] value) {
        JsonNode snapshot = ModerationJson.parse(value);
        if (snapshot == null || !snapshot.isObject()) {
            return null;
        }
        JsonNode version = snapshot.path("version");
        JsonNode words = snapshot.path("words");
        if (!version.isIntegralNumber() || !version.canConvertToInt() || version.asInt() < 1 || !words.isArray()) {
            return null;
        }

        var forbidden = new HashSet<String>();
        for (JsonNode entry : words) {
            if (!entry.isString()) {
                return null;
            }
            String word = stripWhitespace(entry.asString());
            if (!WORD.matcher(word).matches()) {
                return null;
            }
            forbidden.add(foldCase(word));
        }
        return new CensorshipRules(version.asInt(), Set.copyOf(forbidden));
    }

    String censor(String text) {
        if (words.isEmpty()) {
            return text;
        }
        var match = WORD.matcher(text);
        var result = new StringBuilder(text.length());
        while (match.find()) {
            if (words.contains(foldCase(match.group()))) {
                match.appendReplacement(result, "***");
            }
        }
        return match.appendTail(result).toString();
    }

    private static String foldCase(String word) {
        // The shared contract uses ordinal ignore-case, including a distinction between ASCII s/i and ſ/ı.
        var folded = new StringBuilder(word.length());
        word.codePoints().forEach(cp -> {
            int upper = Character.toUpperCase(cp);
            folded.appendCodePoint(cp > 0x7F && upper <= 0x7F ? cp : upper);
        });
        return folded.toString();
    }

    private static String stripWhitespace(String text) {
        int start = 0;
        int end = text.length();
        while (start < end && ChatKey.isWhitespace(text.charAt(start))) {
            start++;
        }
        while (end > start && ChatKey.isWhitespace(text.charAt(end - 1))) {
            end--;
        }
        return text.substring(start, end);
    }
}
