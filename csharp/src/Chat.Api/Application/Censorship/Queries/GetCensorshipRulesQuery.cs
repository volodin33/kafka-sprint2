using Chat.Api.Contracts;
using MediatR;

namespace Chat.Api.Application.Censorship.Queries;

internal sealed record GetCensorshipRulesQuery : IRequest<CensorshipRulesSnapshot?>;

internal sealed class GetCensorshipRulesQueryHandler(CensorshipRulesCache cache)
    : IRequestHandler<GetCensorshipRulesQuery, CensorshipRulesSnapshot?>
{
    public Task<CensorshipRulesSnapshot?> Handle(GetCensorshipRulesQuery request, CancellationToken cancellationToken) =>
        Task.FromResult(cache.Current);
}
