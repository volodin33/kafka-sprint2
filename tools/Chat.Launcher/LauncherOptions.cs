using Microsoft.Extensions.Options;

namespace Chat.Launcher;

/// <summary>Параметры запуска: выбранная реализация Worker и параметры стенда из конфигурации.</summary>
internal sealed class LauncherOptions
{
    public required WorkerKind Kind { get; init; }

    /// <summary>Корень репозитория: пути к Compose-файлам отсчитываются от него.</summary>
    public required string RepoRoot { get; init; }

    public required IOptions<StandOptions> Stand { get; init; }

    public string BaseComposePath => Path.Combine(RepoRoot, "csharp", "compose.yaml");

    public string JavaComposePath => Path.Combine(RepoRoot, "java", "compose.worker.yaml");

    public IReadOnlyList<string> ComposeFiles =>
        Kind == WorkerKind.Java ? [BaseComposePath, JavaComposePath] : [BaseComposePath];
}
