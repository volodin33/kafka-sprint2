using System.ComponentModel.DataAnnotations;
using System.Text.Json.Serialization;

namespace Chat.Api.Contracts;

[JsonUnmappedMemberHandling(JsonUnmappedMemberHandling.Skip)]
public sealed class ProfilePatchRequest : IValidatableObject
{
    private string? _login;
    private string? _displayName;
    private bool _loginSpecified;
    private bool _displayNameSpecified;

    [JsonPropertyName("login")]
    public string? Login
    {
        get => _login;
        init
        {
            _login = value;
            _loginSpecified = true;
        }
    }

    [JsonPropertyName("display_name")]
    public string? DisplayName
    {
        get => _displayName;
        init
        {
            _displayName = value;
            _displayNameSpecified = true;
        }
    }

    public IEnumerable<ValidationResult> Validate(ValidationContext validationContext)
    {
        if (_loginSpecified && string.IsNullOrWhiteSpace(Login))
            yield return new ValidationResult("login должен быть непустой строкой.", ["login"]);

        if (_displayNameSpecified && string.IsNullOrWhiteSpace(DisplayName))
            yield return new ValidationResult("display_name должен быть непустой строкой.", ["display_name"]);
    }
}
