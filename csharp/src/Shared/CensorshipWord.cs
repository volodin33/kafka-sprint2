using System.Globalization;
using System.Text;

namespace Chat.Moderation;

// Единый Unicode-контракт для проверки словаря API и выделения слов в Worker.
internal static class CensorshipWord
{
    internal static bool IsSingleWord(string value)
    {
        if (value.Length == 0)
            return false;

        var first = Rune.GetRuneAt(value, 0);
        return Rune.IsLetterOrDigit(first) && FindEnd(value, first.Utf16SequenceLength) == value.Length;
    }

    // index следует за первым скалярным значением слова.
    internal static int FindEnd(string text, int index)
    {
        while (index < text.Length)
        {
            var rune = Rune.GetRuneAt(text, index);
            if (!IsContinuation(rune))
                break;

            index += rune.Utf16SequenceLength;
        }

        return index;
    }

    private static bool IsContinuation(Rune rune) =>
        Rune.IsLetterOrDigit(rune) ||
        Rune.GetUnicodeCategory(rune) is UnicodeCategory.NonSpacingMark or UnicodeCategory.SpacingCombiningMark
            or UnicodeCategory.EnclosingMark;
}
