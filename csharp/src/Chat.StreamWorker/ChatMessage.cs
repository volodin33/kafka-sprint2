using System.Text.Json;
using System.Text.Unicode;

namespace Chat.StreamWorker;

/// <summary>
/// Пара «получатель, отправитель» из составного ключа входного сообщения.
/// </summary>
internal readonly record struct ChatMessagePair(string Recipient, string Sender);

/// <summary>
/// Поля входного JSON, необходимые модерации: отправитель, получатель и текст сообщения.
/// </summary>
internal readonly record struct ChatMessageFields(string UserId, string RecipientId, string MessageText);

/// <summary>
/// Сообщение, прошедшее проверку формата: пара ключ/JSON совпала, текст message извлечён,
/// исходные байты JSON сохраняются до этапа цензуры.
/// </summary>
internal sealed record ValidatedChatMessage(string RecipientId, string MessageText, byte[] Payload);

/// <summary>
/// Разбор входного контракта сообщения чата.
/// Ключ принимается только в канонически компактной форме ["&lt;получатель&gt;","&lt;отправитель&gt;"]:
/// альтернативное представление пары (пробелы, экранирование, другой порядок) даёт другие байты и другой
/// lookup key в join даже при совпадении партиции, поэтому такие ключи отклоняются.
/// </summary>
internal static class ChatMessageContract
{
    // Каноническая форма однозначна: сериализация разобранной пары теми же настройками должна дать ключ посимвольно.
    // Совпадает с согласованным продьюсером ключа топика сообщений (JsonSerializer.Serialize по умолчанию).
    private static readonly JsonSerializerOptions CanonicalJsonOptions = new();

    // Дубли полей делают контракт неоднозначным (TryGetProperty видит последнее значение, сторонний парсер — первое);
    // JsonDocument честно бросает JsonException, синтаксис/комментарии/хвостовые данные и так отклоняются.
    private static readonly JsonDocumentOptions StrictDocumentOptions = new() { AllowDuplicateProperties = false };

    public static bool TryParseKey(string? key, out ChatMessagePair pair)
    {
        pair = default;
        if (string.IsNullOrEmpty(key))
            return false;

        string[]? elements;
        try
        {
            // Ошибки разбора строк внутри массива заворачиваются в JsonException.
            elements = JsonSerializer.Deserialize<string[]>(key, CanonicalJsonOptions);
        }
        catch (JsonException)
        {
            return false;
        }

        if (elements is null || elements.Length != 2
            || string.IsNullOrWhiteSpace(elements[0]) || string.IsNullOrWhiteSpace(elements[1])
            || elements[0].Contains('\uFFFD') || elements[1].Contains('\uFFFD'))
            return false;

        if (!string.Equals(JsonSerializer.Serialize(elements, CanonicalJsonOptions), key, StringComparison.Ordinal))
            return false;

        pair = new ChatMessagePair(elements[0], elements[1]);
        return true;
    }

    public static bool TryParsePayload(byte[] payload, out ChatMessageFields fields)
    {
        fields = default;

        // Битый UTF-8 нельзя ни сверить с блокировкой, ни безопасно ретранслировать — запись отбрасывается.
        // Байты не изменяются, строка для проверки не материализуется.
        if (!Utf8.IsValid(payload))
            return false;

        try
        {
            // Один узкий контур JsonDocument: разбор (с запретом дублей полей и распаковкой имён полей) и ленивое
            // чтение значений. Недопустимый UTF-16 (непарный суррогат в \u-экранировании) на части рантаймов .NET 10
            // бросает InvalidOperationException, а не заменяется на U+FFFD — тот случай закрыт проверкой ниже.
            using var document = JsonDocument.Parse(payload, StrictDocumentOptions);
            if (document.RootElement.ValueKind != JsonValueKind.Object)
                return false;

            if (!TryGetMeaningfulString(document.RootElement, "user_id", out var userId)
                || !TryGetMeaningfulString(document.RootElement, "recipient_id", out var recipientId)
                || !TryGetString(document.RootElement, "message", out var messageText))
                return false;

            fields = new ChatMessageFields(userId, recipientId, messageText);
            return true;
        }
        catch (JsonException)
        {
            // Синтаксис, комментарии, хвостовые данные, дубли полей — контракт неоднозначен, запись отбрасывается.
            return false;
        }
        catch (InvalidOperationException)
        {
            // Распаковка текста JSON с недопустимым UTF-16 — пару нельзя сверить с блокировкой,
            // а текст нельзя безопасно цензурировать и пересериализовать.
            return false;
        }
    }

    /// <summary>
    /// Пересобирает JSON сообщения после цензуры: текст message заменяется на зацензурированный,
    /// censorship_version выставляется в версию применённого снимка. Остальные известные и дополнительные
    /// поля копируются без изменений в исходном порядке; вход уже прошёл строгий разбор, поэтому дублей нет.
    /// Входная censorship_version заменяется (на своём месте, если была; иначе дописывается в конец).
    /// Возвращает false, если пересобрать JSON не удалось: копирование дополнительных полей может бросить
    /// InvalidOperationException при недопустимом UTF-16 в их строках (например escape "\uD800" в x_extra) —
    /// такую запись безопасно ретранслировать нельзя, и вызывающая сторона обязана отбросить сообщение.
    /// </summary>
    public static bool TryBuildCensoredPayload(
        byte[] payload, string censoredMessage, int censorshipVersion, out byte[] result)
    {
        result = [];
        try
        {
            using var document = JsonDocument.Parse(payload, StrictDocumentOptions);
            using var output = new MemoryStream(payload.Length + 32);
            using (var writer = new Utf8JsonWriter(output))
            {
                writer.WriteStartObject();
                var versionWritten = false;
                foreach (var property in document.RootElement.EnumerateObject())
                {
                    if (property.NameEquals("message"u8))
                    {
                        writer.WriteString("message"u8, censoredMessage);
                    }
                    else if (property.NameEquals("censorship_version"u8))
                    {
                        writer.WriteNumber("censorship_version"u8, censorshipVersion);
                        versionWritten = true;
                    }
                    else
                    {
                        property.WriteTo(writer);
                    }
                }

                if (!versionWritten)
                    writer.WriteNumber("censorship_version"u8, censorshipVersion);
                writer.WriteEndObject();
            }

            result = output.ToArray();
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

    private static bool TryGetString(JsonElement root, string propertyName, out string value)
    {
        value = string.Empty;
        if (!root.TryGetProperty(propertyName, out var property) || property.ValueKind != JsonValueKind.String)
            return false;

        value = property.GetString() ?? string.Empty;
        return true;
    }

    private static bool TryGetMeaningfulString(JsonElement root, string propertyName, out string value)
    {
        if (!TryGetString(root, propertyName, out value))
            return false;

        // Недопустимый Unicode в строке (непарный суррогат в \u-экранировании): часть рантаймов .NET 10
        // заменяет его на U+FFFD вместо исключения. Такой идентификатор неоднозначен и каноническому
        // ключу не соответствует, поэтому отклоняется явно.
        return !string.IsNullOrWhiteSpace(value) && !value.Contains('\uFFFD');
    }
}
