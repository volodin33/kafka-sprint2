using Chat.Api.Data;
using MediatR;
using Microsoft.EntityFrameworkCore;

namespace Chat.Api.Application.Profiles.Queries;

internal sealed record GetUserProfileQuery(string UserId) : IRequest<ProfileDetails?>;

internal sealed class GetUserProfileQueryHandler(AppDbContext db, ProfileIdAliases profileIds)
    : IRequestHandler<GetUserProfileQuery, ProfileDetails?>
{
    public Task<ProfileDetails?> Handle(GetUserProfileQuery request, CancellationToken cancellationToken)
    {
        var userId = profileIds.ToStoredId(request.UserId);
        return db.Profiles
            .Where(profile => profile.UserId == userId)
            .Select(profile => new ProfileDetails(profile.UserId, profile.Login, profile.DisplayName))
            .FirstOrDefaultAsync(cancellationToken);
    }
}
