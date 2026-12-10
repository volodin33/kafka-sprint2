using MediatR;

namespace Chat.Api.Application.Blocks.Queries;

internal sealed record GetOwnBlocksQuery(string OwnerId) : IRequest<IReadOnlyList<string>?>;
