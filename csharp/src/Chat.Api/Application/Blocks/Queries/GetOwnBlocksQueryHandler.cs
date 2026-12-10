using Chat.Api.Data;
using Chat.Api.Internal;
using MediatR;

namespace Chat.Api.Application.Blocks.Queries;

internal sealed class GetOwnBlocksQueryHandler(IWorkerBlocksClient workerBlocksClient, ProfileIdAliases profileIds)
    : IRequestHandler<GetOwnBlocksQuery, IReadOnlyList<string>?>
{
    public async Task<IReadOnlyList<string>?> Handle(GetOwnBlocksQuery request, CancellationToken cancellationToken)
        => profileIds.ToNames(await workerBlocksClient.GetBlockedSenderIdsAsync(request.OwnerId, cancellationToken));
}
