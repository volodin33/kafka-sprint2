namespace Chat.Api.Data;

/// <summary>
/// Минимальный профиль пользователя: неизменяемый идентификатор, уникальный логин и отображаемое имя.
/// Хранится в SQLite и переживает перезапуск API.
/// </summary>
public sealed class UserProfile
{
    public required string UserId { get; init; }

    public required string Login { get; set; }

    public required string DisplayName { get; set; }
}
