using System.Text.Json;
using System.Text.Json.Serialization;

namespace Chat.Api.Contracts;

/// <summary>Снимок словаря цензуры: тело PUT /admin/censorship-rules и записи топика censorship_rules.</summary>
public sealed record CensorshipRulesSnapshot(
    [property: JsonPropertyName("version")] int Version,
    [property: JsonPropertyName("words")] string[] Words);
