using MediatR;
using Microsoft.Extensions.Logging;
using Streamiz.Kafka.Net;
using Streamiz.Kafka.Net.Errors;
using Streamiz.Kafka.Net.State;

namespace Chat.StreamWorker.Application.Blocks.Queries;

/// <summary>
/// Читает применённые блокировки из RocksDB-хранилища блокировок Streamiz (blocked-users-store)
/// текущего экземпляра; отдельная подписка на Kafka не создаётся. Ответ отражает только записи
/// is_blocked=true по точному recipient ID. Пока поток не готов, хранилище восстанавливается или
/// остановлено, возвращается <see langword="null"/> — ложный пустой список в окне недоступности
/// не допускается.
/// </summary>
internal sealed class GetAppliedBlocksQueryHandler(KafkaStreamWorker worker, ILogger<GetAppliedBlocksQueryHandler> logger)
    : IRequestHandler<GetAppliedBlocksQuery, IReadOnlyList<string>?>
{
    public Task<IReadOnlyList<string>?> Handle(GetAppliedBlocksQuery request, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();

        IReadOnlyKeyValueStore<string, BlockState>? store;
        try
        {
            store = worker.GetBlockStore();
        }
        catch (Exception exception) when (exception is IllegalStateException or InvalidStateStoreException or ObjectDisposedException)
        {
            // Поток не в RUNNING/REBALANCING, магазин не инициализирован (восстановление/rebalance) или уже закрыт.
            LogUnavailable($"store query rejected: {exception.GetType().Name}");
            return Task.FromResult<IReadOnlyList<string>?>(null);
        }

        if (store is null)
        {
            LogUnavailable("поток ещё не создан или уже остановлен");
            return Task.FromResult<IReadOnlyList<string>?>(null);
        }

        try
        {
            return Task.FromResult<IReadOnlyList<string>?>(CollectBlockedSenders(store, request.RecipientId, cancellationToken));
        }
        catch (Exception exception) when (exception is InvalidStateStoreException or ObjectDisposedException)
        {
            // Хранилище закрылось посреди чтения (остановка/ребаланс) — результат неполон, отвечаем недоступностью.
            LogUnavailable($"store read failed: {exception.GetType().Name}");
            return Task.FromResult<IReadOnlyList<string>?>(null);
        }
    }

    /// <summary>
    /// Собирает отправителей с актуальной блокировкой пары «получатель, отправитель» для заданного получателя.
    /// Итерация идёт по всем записям хранилища: состояние стенда невелико, а строгий разбор канонического
    /// ключа <see cref="ChatMessageContract.TryParseKey"/> гарантирует, что учитываются только валидные пары
    /// с точным совпадением recipient ID (Ordinal). Дубликатов нет — ключ хранилища уникален.
    /// Перечисление синхронное и потенциально длительное, поэтому отмена проверяется на каждом шаге;
    /// foreach освобождает перечислитель хранилища и при выбросе отмены.
    /// </summary>
    private static List<string> CollectBlockedSenders(
        IReadOnlyKeyValueStore<string, BlockState> store, string recipientId, CancellationToken cancellationToken)
    {
        var blockedSenders = new List<string>();
        foreach (var entry in store.All())
        {
            cancellationToken.ThrowIfCancellationRequested();

            if (!ChatMessageContract.TryParseKey(entry.Key, out var pair)
                || !string.Equals(pair.Recipient, recipientId, StringComparison.Ordinal)
                || entry.Value is not { IsBlocked: true })
                continue;

            blockedSenders.Add(pair.Sender);
        }

        blockedSenders.Sort(StringComparer.Ordinal);
        return blockedSenders;
    }

    private void LogUnavailable(string reason)
        => logger.LogDebug("внутренний маршрут блокировок временно недоступен: {Reason}", reason);
}
