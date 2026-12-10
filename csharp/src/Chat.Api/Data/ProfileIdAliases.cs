namespace Chat.Api.Data;

/// <summary>Связь новых имён тестовых профилей с идентификаторами в ранее созданной базе.</summary>
internal sealed class ProfileIdAliases
{
    private readonly Dictionary<string, string> _storedIds = new(StringComparer.Ordinal);

    // Инициализатор заполняет соответствия до начала обработки запросов.
    public void Add(string name, string storedId) => _storedIds.Add(name, storedId);

    public string ToStoredId(string id) => _storedIds.GetValueOrDefault(id, id);

    public IReadOnlyList<string>? ToNames(IReadOnlyList<string>? storedIds)
        => _storedIds.Count == 0 || storedIds is null ? storedIds : [.. storedIds.Select(ToName)];

    private string ToName(string storedId)
    {
        foreach (var (name, id) in _storedIds)
        {
            if (id == storedId)
                return name;
        }

        return storedId;
    }
}
