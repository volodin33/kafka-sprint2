using Chat.Api.Data;

namespace Chat.Api.Application.Profiles;

internal static class ProfileData
{
    public static async Task<UserProfile> FindOwnProfileAsync(
        AppDbContext db,
        string userId,
        CancellationToken cancellationToken)
        => await db.Profiles.FindAsync([userId], cancellationToken)
            ?? throw new InvalidOperationException("профиль аутентифицированного пользователя отсутствует в базе.");

    public static ProfileDetails ToDetails(UserProfile profile)
        => new(profile.UserId, profile.Login, profile.DisplayName);
}
