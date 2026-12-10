namespace Chat.Launcher;

/// <summary>Реализация Worker, обрабатывающая топики стенда.</summary>
internal enum WorkerKind
{
    Net,
    Java,
}

internal static class WorkerKindExtensions
{
    // Образ Java Worker задан явно в java/compose.worker.yaml; .NET Worker собирается из csharp/Dockerfile.
    private const string JavaImageMarker = "chat-java-stream-worker";

    public static string Label(this WorkerKind kind) => kind == WorkerKind.Java ? "java" : "net";

    public static WorkerKind FromImage(string image) =>
        image.Contains(JavaImageMarker, StringComparison.OrdinalIgnoreCase) ? WorkerKind.Java : WorkerKind.Net;
}
