using System.Text.Json.Serialization;

namespace Chat.StreamWorker.Contracts;

/// <summary>Ответ внутреннего маршрута блокировок: отправители с применённой блокировкой получателя.</summary>
public sealed record BlockedSendersResponse(
    [property: JsonPropertyName("blocked_sender_ids")] string[] BlockedSenderIds);

/// <summary>Тело ошибки внутреннего маршрута блокировок (400/503/500).</summary>
public sealed record ErrorResponse(
    [property: JsonPropertyName("error")] string Error);
