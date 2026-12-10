using MediatR;

namespace Chat.StreamWorker.Application.Blocks.Queries;

/// <summary>
/// Запрос актуальных блокировок получателя из именованного RocksDB-хранилища Streamiz текущего
/// экземпляра. Результат <see langword="null"/> означает, что хранилище временно недоступно:
/// поток не создан, восстанавливается, ребалансируется или уже остановлен.
/// </summary>
internal sealed record GetAppliedBlocksQuery(string RecipientId) : IRequest<IReadOnlyList<string>?>;
