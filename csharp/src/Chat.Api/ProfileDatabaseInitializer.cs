using Chat.Api.Data;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Options;

namespace Chat.Api;

/// <summary>
/// Создаёт схему SQLite и наполняет базу заранее созданными профилями из конфигурации.
/// Зарегистрирован после ValidateOnStart: неверная конфигурация отклоняется до создания базы.
/// Заполняет пустую таблицу и подключает совместимые имена для существующих тестовых профилей.
/// </summary>
internal sealed class ProfileDatabaseInitializer(IServiceProvider services, ProfileIdAliases profileIds) : IHostedService
{
    private static readonly (string Name, string LegacyId, string Login, string LegacyLogin, string LegacyDisplayName)[]
        TestProfiles =
        [
            ("Alice", "user-a", "alice", "alice", "Alice A."),
            ("Hatter", "user-b", "hatter", "bob", "Bob B.")
        ];

    public async Task StartAsync(CancellationToken cancellationToken)
    {
        using var scope = services.CreateScope();
        var db = scope.ServiceProvider.GetRequiredService<AppDbContext>();
        await db.Database.EnsureCreatedAsync(cancellationToken);

        var seedProfiles = scope.ServiceProvider.GetRequiredService<IOptions<ApiOptions>>().Value.Profiles;
        if (await db.Profiles.AnyAsync(cancellationToken))
        {
            await ConfigureLegacyTestProfilesAsync(db, seedProfiles, cancellationToken);
            return;
        }

        db.Profiles.AddRange(seedProfiles.Select(profile => new UserProfile
        {
            UserId = profile.UserId!,
            Login = profile.Login!,
            DisplayName = profile.DisplayName!
        }));
        await db.SaveChangesAsync(cancellationToken);
    }

    private async Task ConfigureLegacyTestProfilesAsync(
        AppDbContext db, IReadOnlyList<ApiOptions.ProfileSeedOptions> seedProfiles, CancellationToken cancellationToken)
    {
        foreach (var (name, legacyId, login, legacyLogin, legacyDisplayName) in TestProfiles)
        {
            if (!seedProfiles.Any(profile => profile.UserId == name && profile.Login == login && profile.DisplayName == name))
                continue;

            var matchingIds = await db.Profiles
                .Where(profile => profile.UserId == legacyId || profile.UserId == name)
                .Select(profile => profile.UserId)
                .ToArrayAsync(cancellationToken);
            if (matchingIds.Length != 1 || matchingIds[0] != legacyId)
                continue;

            profileIds.Add(name, legacyId);

            // Обновляем только штатные начальные данные. Пользовательские значения и занятый логин сохраняются.
            await db.Profiles
                .Where(profile => profile.UserId == legacyId
                    && profile.Login == legacyLogin && profile.DisplayName == legacyDisplayName
                    && !db.Profiles.Any(other => other.UserId != legacyId && other.Login == login))
                .ExecuteUpdateAsync(setters => setters
                    .SetProperty(profile => profile.Login, login)
                    .SetProperty(profile => profile.DisplayName, name), cancellationToken);
        }
    }

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
}
