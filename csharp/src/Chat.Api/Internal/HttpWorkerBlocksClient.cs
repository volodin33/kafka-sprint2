using System.Net;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace Chat.Api.Internal;

/// <summary>
/// HTTP-вызов внутреннего маршрута Worker. Согласованный контракт: 200 и JSON
/// {"blocked_sender_ids":["sender-a"]} (пустой список — 200 с []) по точному recipient_id;
/// 400 — невалидный recipient_id; 503 — восстановление состояния или недоступное хранилище.
/// Любой неуспешный исход, повреждённый JSON или сетевой сбой трактуется как временная недоступность (null).
/// </summary>
internal sealed class HttpWorkerBlocksClient(HttpClient httpClient, ILogger<HttpWorkerBlocksClient> logger)
    : IWorkerBlocksClient
{
    private static readonly JsonSerializerOptions StrictResponseOptions = new()
    {
        AllowDuplicateProperties = false,
        ReadCommentHandling = JsonCommentHandling.Disallow
    };

    public async Task<IReadOnlyList<string>?> GetBlockedSenderIdsAsync(
        string recipientId, CancellationToken cancellationToken)
    {
        try
        {
            using var response = await httpClient.GetAsync(
                $"/internal/blocks?recipient_id={Uri.EscapeDataString(recipientId)}", cancellationToken);
            if (response.StatusCode != HttpStatusCode.OK)
            {
                logger.LogWarning(
                    "Внутренний маршрут блокировок недоступен: Worker вернул {StatusCode} для {RecipientId}.",
                    (int)response.StatusCode, recipientId);
                return null;
            }

            // Worker передаёт JSON в UTF-8, независимо от charset в заголовке.
            await using var stream = await response.Content.ReadAsStreamAsync(cancellationToken);
            var payload = await JsonSerializer.DeserializeAsync<WorkerBlocksResponse>(
                stream, StrictResponseOptions, cancellationToken);
            if (payload?.BlockedSenderIds is not { } senderIds || Array.IndexOf(senderIds, null) >= 0)
            {
                logger.LogWarning("Внутренний маршрут блокировок вернул неожиданный JSON для {RecipientId}.", recipientId);
                return null;
            }

            return senderIds;
        }
        catch (Exception exception) when (exception is HttpRequestException or IOException or JsonException
                                            or InvalidOperationException
                                            || exception is OperationCanceledException
                                            && !cancellationToken.IsCancellationRequested)
        {
            // Сетевой сбой, таймаут HttpClient или повреждённый ответ — временная недоступность по контракту.
            logger.LogWarning(exception, "Внутренний маршрут блокировок не отвечает для {RecipientId}.", recipientId);
            return null;
        }
    }

    private sealed class WorkerBlocksResponse
    {
        [JsonPropertyName("blocked_sender_ids")]
        public required string[] BlockedSenderIds { get; init; }

        // При чтении дополнительных полей проверяются и их дубликаты.
        [JsonInclude, JsonExtensionData]
        private Dictionary<string, JsonElement>? AdditionalProperties { get; set; }
    }
}
