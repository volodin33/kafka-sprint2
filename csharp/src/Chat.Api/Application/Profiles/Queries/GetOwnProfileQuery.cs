using Chat.Api.Data;
using MediatR;

namespace Chat.Api.Application.Profiles.Queries;

internal sealed record GetOwnProfileQuery(string UserId) : IRequest<ProfileDetails>;

internal sealed class GetOwnProfileQueryHandler(AppDbContext db) : IRequestHandler<GetOwnProfileQuery, ProfileDetails>
{
    public async Task<ProfileDetails> Handle(GetOwnProfileQuery request, CancellationToken cancellationToken)
    {
        var profile = await ProfileData.FindOwnProfileAsync(db, request.UserId, cancellationToken);
        return ProfileData.ToDetails(profile);
    }
}
