using System.ComponentModel.DataAnnotations;
using System.Text.Json.Serialization;
using Chat.Moderation;

namespace Chat.Api.Contracts;

public sealed class CensorshipRulesRequest : IValidatableObject
{
    [JsonPropertyName("version")]
    [JsonNumberHandling(JsonNumberHandling.Strict)]
    [Range(1, int.MaxValue, ErrorMessage = "version обязателен и должен быть целым положительным числом.")]
    public required int Version { get; init; }

    [JsonPropertyName("words")]
    [Required(ErrorMessage = "words обязателен и должен быть массивом строк.")]
    public required string[] Words { get; init; }

    public IEnumerable<ValidationResult> Validate(ValidationContext validationContext)
    {
        for (var index = 0; index < Words.Length; index++)
        {
            var word = Words[index];
            var member = $"words[{index}]";
            if (word is null)
            {
                yield return new ValidationResult($"{member} должен быть строкой.", [member]);
                yield break;
            }

            if (!CensorshipWord.IsSingleWord(word.Trim()))
            {
                yield return new ValidationResult(
                    $"{member} после обрезки пробелов должен быть одним словом.", [member]);
                yield break;
            }
        }
    }
}
