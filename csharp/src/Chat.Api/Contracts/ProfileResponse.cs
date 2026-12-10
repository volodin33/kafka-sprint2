using System.Text.Json.Serialization;

namespace Chat.Api.Contracts;

public sealed record ProfileResponse(
    [property: JsonPropertyName("user_id")] string UserId,
    [property: JsonPropertyName("login")] string Login,
    [property: JsonPropertyName("display_name")] string DisplayName);
