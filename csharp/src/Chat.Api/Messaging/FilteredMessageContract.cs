using System.Text.Json;
using System.Text.Unicode;

namespace Chat.Api.Messaging;

/// <summary>
/// Проверка записи filtered_messages перед онлайн-доставкой: корректный UTF-8, строгий JSON-объект
/// без дублей полей и обязательные строковые поля контракта (user_id, recipient_id, message, message_id,
/// timestamp). JSON после проверки не пересобирается — клиенту отправляются исходные байты, чтобы
/// censorship_version и остальные поля дошли как есть.
/// </summary>
internal static class FilteredMessageContract
{
    private static readonly JsonDocumentOptions StrictDocumentOptions = new()
    {
        AllowDuplicateProperties = false,
        CommentHandling = JsonCommentHandling.Disallow,
        MaxDepth = 32
    };

    public static bool TryValidatePayload(byte[] payload, out string recipientId)
    {
        recipientId = string.Empty;

        // Битый UTF-8 нельзя ни сверить с ключом, ни отправить как корректный text-фрейм.
        if (!Utf8.IsValid(payload))
            return false;

        try
        {
            using var document = JsonDocument.Parse(payload, StrictDocumentOptions);
            if (document.RootElement.ValueKind != JsonValueKind.Object)
                return false;

            if (!TryGetNonEmptyString(document.RootElement, "user_id", out _)
                || !TryGetNonEmptyString(document.RootElement, "recipient_id", out recipientId)
                || !TryGetNonEmptyString(document.RootElement, "message_id", out _)
                || !TryGetNonEmptyString(document.RootElement, "timestamp", out _))
                return false;

            return IsString(document.RootElement, "message");
        }
        catch (JsonException)
        {
            return false;
        }
        catch (InvalidOperationException)
        {
            // Распаковка строк с недопустимым UTF-16 (\uD800) на части рантаймов .NET 10 бросает
            // InvalidOperationException — такую запись безопасно считать malformed.
            return false;
        }
    }

    private static bool TryGetNonEmptyString(JsonElement root, string name, out string value)
    {
        value = string.Empty;
        if (!root.TryGetProperty(name, out var property) || property.ValueKind != JsonValueKind.String)
            return false;

        try
        {
            value = property.GetString() ?? string.Empty;
        }
        catch (InvalidOperationException)
        {
            return false;
        }

        return value.Length > 0;
    }

    private static bool IsString(JsonElement root, string name)
        => root.TryGetProperty(name, out var property) && property.ValueKind == JsonValueKind.String;
}
