using System.Security.Claims;

namespace Chat.Api.Auth;

public static class ApiClaimsPrincipalExtensions
{
    /// <summary>Возвращает идентификатор пользователя из заголовка X-User-Id.</summary>
    /// <exception cref="InvalidOperationException">У пользователя нет идентификатора.</exception>
    public static string GetRequiredUserId(this ClaimsPrincipal user)
        => user.FindFirstValue(ClaimTypes.NameIdentifier)
            ?? throw new InvalidOperationException("В удостоверении пользователя отсутствует идентификатор.");
}
