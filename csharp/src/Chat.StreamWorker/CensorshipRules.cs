using System.Text;
using System.Text.Json;
using System.Text.Unicode;
using Chat.Moderation;

namespace Chat.StreamWorker;

/// <summary>
/// Неизменяемый снимок словаря цензуры из компактируемого топика censorship_rules.
/// Контракт записи: постоянный UTF-8 ключ <see cref="DictionaryKey"/>, значение — {"version":N,"words":["слово"]}.
/// version — целое положительное число; пустой words — явное снятие всех запретов. Каждый снимок заменяет
/// словарь целиком (порядок записей в одной партиции топика). Неизвестные поля игнорируются.
/// </summary>
internal sealed class CensorshipRules
{
    /// <summary>Постоянный UTF-8 ключ единственной записи словаря в топике censorship_rules.</summary>
    public const string DictionaryKey = "dictionary";

    /// <summary>Символ маски: каждое запрещённое слово целиком заменяется на "***"; пробелы и пунктуация сохраняются.</summary>
    private const string Mask = "***";

    private static readonly JsonDocumentOptions StrictDocumentOptions = new() { AllowDuplicateProperties = false };

    private readonly HashSet<string> _forbiddenWords;

    public int Version { get; }

    private CensorshipRules(int version, HashSet<string> forbiddenWords)
    {
        Version = version;
        _forbiddenWords = forbiddenWords;
    }

    /// <summary>
    /// Разбирает сырое значение записи правил. Возвращает false для отсутствующего (tombstone/пустого)
    /// или некорректного снимка: битый UTF-8, синтаксис JSON, дубли полей, нечисловая/неположительная version,
    /// отсутствующий/не массив words, не строковые элементы, недопустимый UTF-16 в строках, а также элемент,
    /// который после обрезки внешних пробелов не является одним полным словом по токен-контракту маскера
    /// (пробельный, пустой, многословный элемент и т.п.) — такое правило невыполнимо, снимок отклоняется целиком.
    /// Отклонённый снимок безопасно применить нельзя — вызывающая сторона обязана не выпускать сообщение (fail-closed).
    /// Только явный пустой массив words означает снятие запретов.
    /// </summary>
    public static bool TryParse(byte[]? payload, out CensorshipRules rules)
    {
        rules = null!;
        if (payload is null || payload.Length == 0)
            return false;

        // Битый UTF-8 нельзя ни разобрать, ни безопасно интерпретировать.
        if (!Utf8.IsValid(payload))
            return false;

        try
        {
            using var document = JsonDocument.Parse(payload, StrictDocumentOptions);
            var root = document.RootElement;
            if (root.ValueKind != JsonValueKind.Object)
                return false;

            if (!root.TryGetProperty("version", out var versionProperty)
                || versionProperty.ValueKind != JsonValueKind.Number
                || !versionProperty.TryGetInt32(out var version)
                || version < 1)
                return false;

            if (!root.TryGetProperty("words", out var wordsProperty) || wordsProperty.ValueKind != JsonValueKind.Array)
                return false;

            var words = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
            foreach (var element in wordsProperty.EnumerateArray())
            {
                if (element.ValueKind != JsonValueKind.String)
                    return false;

                // GetString может бросить InvalidOperationException при недопустимом UTF-16 (\uD800) — снимок битый.
                var word = element.GetString();
                if (word is null)
                    return false;

                // Допустимы только внешние пробелы; ядро элемента обязано быть одним полным словом,
                // иначе правило никогда не совпадёт с токеном и весь снимок отклоняется (fail-closed).
                word = word.Trim();
                if (!CensorshipWord.IsSingleWord(word))
                    return false;
                words.Add(word);
            }

            rules = new CensorshipRules(version, words);
            return true;
        }
        catch (JsonException)
        {
            return false;
        }
        catch (InvalidOperationException)
        {
            return false;
        }
    }

    /// <summary>
    /// Заменяет целые запрещённые слова на маску "***". Токен-контракт совпадает с валидацией словаря
    /// (<see cref="CensorshipWord.IsSingleWord"/>): слово начинается с буквы (Lu/Ll/Lt/Lm/Lo) или десятичной цифры (Nd)
    /// и продолжается буквами, цифрами и комбинируемыми знаками (Mn/Mc/Me); итерация идёт по скалярным
    /// значениям Unicode (Rune), поэтому буквы за пределами BMP (Deseret и др.) входят в слово целиком.
    /// Регистр не учитывается, окружающий текст, пробелы и пунктуация сохраняются; слово-подстрока
    /// ("дурацкий" при запрете "дурак") не маскируется, потому что сравнивается весь токен.
    /// Пустой словарь возвращает текст без изменений.
    /// </summary>
    public string Censor(string text)
    {
        if (_forbiddenWords.Count == 0 || text.Length == 0)
            return text;

        var forbiddenWords = _forbiddenWords.GetAlternateLookup<ReadOnlySpan<char>>();
        var builder = new StringBuilder(text.Length);
        var index = 0;
        while (index < text.Length)
        {
            var rune = Rune.GetRuneAt(text, index);
            if (Rune.IsLetterOrDigit(rune))
            {
                var start = index;
                index = CensorshipWord.FindEnd(text, index + rune.Utf16SequenceLength);

                var token = text.AsSpan(start, index - start);
                builder.Append(forbiddenWords.Contains(token) ? Mask : token);
            }
            else
            {
                builder.Append(text.AsSpan(index, rune.Utf16SequenceLength));
                index += rune.Utf16SequenceLength;
            }
        }

        return builder.ToString();
    }

}
