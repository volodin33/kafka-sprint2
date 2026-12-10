using Chat.Api.Data;
using MediatR;
using Microsoft.Data.Sqlite;
using Microsoft.EntityFrameworkCore;

namespace Chat.Api.Application.Profiles.Commands;

// Null в полях команды означает, что поле не нужно обновлять. Null в результате означает занятый логин.
internal sealed record UpdateOwnProfileCommand(string UserId, string? Login, string? DisplayName)
    : IRequest<ProfileDetails?>;

internal sealed class UpdateOwnProfileCommandHandler(AppDbContext db)
    : IRequestHandler<UpdateOwnProfileCommand, ProfileDetails?>
{
    private const int SqliteConstraintUnique = 2067;

    public async Task<ProfileDetails?> Handle(UpdateOwnProfileCommand request, CancellationToken cancellationToken)
    {
        var (userId, login, displayName) = request;

        // Уникальный индекс использует BINARY. Транзакция объединяет NOCASE-проверку и запись,
        // чтобы два запроса не заняли один логин одновременно, используя разный регистр.
        await using var transaction = login is null
            ? null
            : await db.Database.BeginTransactionAsync(cancellationToken);

        var profile = await ProfileData.FindOwnProfileAsync(db, userId, cancellationToken);
        if (login is not null && !string.Equals(login, profile.Login, StringComparison.Ordinal))
        {
            var loginIsTaken = await db.Profiles.AnyAsync(
                candidate => candidate.UserId != userId && EF.Functions.Collate(candidate.Login, "NOCASE") == login,
                cancellationToken);
            if (loginIsTaken)
                return null;

            profile.Login = login;
        }

        if (displayName is not null)
            profile.DisplayName = displayName;

        try
        {
            await db.SaveChangesAsync(cancellationToken);
        }
        catch (DbUpdateException exception) when (login is not null && exception.InnerException is SqliteException
        {
            SqliteExtendedErrorCode: SqliteConstraintUnique
        })
        {
            return null;
        }

        if (transaction is not null)
            await transaction.CommitAsync(cancellationToken);

        return ProfileData.ToDetails(profile);
    }
}
