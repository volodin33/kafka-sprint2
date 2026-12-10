using System.ComponentModel.DataAnnotations;
using System.Text.Json.Serialization;

namespace Chat.Api.Contracts;

public sealed class SendMessageRequest
{
    [JsonPropertyName("recipient_id")]
    [Required(ErrorMessage = "recipient_id обязателен и должен быть непустой строкой.")]
    public required string RecipientId { get; init; }

    [JsonPropertyName("message")]
    [Required(AllowEmptyStrings = true, ErrorMessage = "message обязателен и должен быть непустой строкой.")]
    [MinLength(1, ErrorMessage = "message обязателен и должен быть непустой строкой.")]
    public required string Message { get; init; }
}
