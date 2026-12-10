using System.Security.Claims;
using Microsoft.AspNetCore.Mvc;

namespace Chat.Api.Auth;

/// <summary>
/// Определяет пользователя тестового стенда по заголовку X-User-Id. Токены и авторизация не используются.
/// </summary>
public sealed class UserIdHeaderMiddleware(RequestDelegate next)
{
    public const string HeaderName = "X-User-Id";

    public async Task InvokeAsync(HttpContext context)
    {
        // Идентификатор обязателен только для маршрутов, привязанных к пользователю.
        // Для WebSocket дополнительно принимается параметр запроса: браузерный WebSocket
        // не умеет кастомные заголовки; заголовок X-User-Id остаётся основным способом.
        var userId = context.Request.Headers[HeaderName].FirstOrDefault();
        if (string.IsNullOrWhiteSpace(userId) && context.Request.Path.StartsWithSegments("/ws"))
            userId = context.Request.Query["user_id"].FirstOrDefault();

        var userBound = context.Request.Path.Value is { } path
            && (path.StartsWith("/messages", StringComparison.Ordinal)
                || path.StartsWith("/me", StringComparison.Ordinal)
                || path.StartsWith("/users", StringComparison.Ordinal)
                || path.StartsWith("/ws", StringComparison.Ordinal));
        if (userBound && string.IsNullOrWhiteSpace(userId))
        {
            context.Response.StatusCode = StatusCodes.Status400BadRequest;
            await context.Response.WriteAsJsonAsync(new ProblemDetails
            {
                Status = StatusCodes.Status400BadRequest,
                Title = $"Отсутствует заголовок {HeaderName}.",
                Detail = $"Передайте идентификатор пользователя заголовком {HeaderName}: <user id>.",
            });
            return;
        }

        if (!string.IsNullOrWhiteSpace(userId))
        {
            context.User = new ClaimsPrincipal(new ClaimsIdentity(
                [new Claim(ClaimTypes.NameIdentifier, userId.Trim())], authenticationType: "UserIdHeader"));
        }

        await next(context);
    }
}
