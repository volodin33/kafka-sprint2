namespace Chat.Api.Internal;

/// <summary>
/// Клиент внутреннего маршрута Worker GET /internal/blocks?recipient_id=.
/// null в результате означает временную недоступность: API обязан ответить 503, а не выдать пустой список.
/// </summary>
internal interface IWorkerBlocksClient
{
    Task<IReadOnlyList<string>?> GetBlockedSenderIdsAsync(string recipientId, CancellationToken cancellationToken);
}
