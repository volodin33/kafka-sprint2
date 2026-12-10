using System.Diagnostics;
using System.Text;

namespace Chat.Launcher;

/// <summary>Состояние контейнера Worker.</summary>
internal sealed record WorkerState(string Image, bool Running);

/// <summary>Запуск команд docker compose как внешних процессов.</summary>
internal sealed class DockerCompose(LauncherOptions options)
{
    public async Task<WorkerState?> InspectWorkerAsync(CancellationToken cancellationToken)
    {
        var lines = await RunAsync(
                $"compose -f \"{options.BaseComposePath}\" ps worker --format \"{{{{.Image}}}}|{{{{.Status}}}}\"",
                cancellationToken)
            .ConfigureAwait(false);
        var line = lines.FirstOrDefault();
        if (string.IsNullOrWhiteSpace(line))
            return null;

        var parts = line.Split('|', 2);
        var running = parts.Length > 1 && parts[1].Trim().StartsWith("Up", StringComparison.OrdinalIgnoreCase);
        return new WorkerState(parts[0].Trim(), running);
    }

    /// <summary>Штатная остановка Worker: SIGTERM позволяет зафиксировать смещения.</summary>
    public async Task StopWorkerAsync(CancellationToken cancellationToken)
    {
        await RunAsync($"compose -f \"{options.BaseComposePath}\" stop worker", cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Запускает Kafka отсоединённо; лаунчер сам ждёт брокер и инициализирует топики.</summary>
    public async Task StartKafkaAsync(CancellationToken cancellationToken)
    {
        await RunAsync($"compose -f \"{options.BaseComposePath}\" up -d kafka", cancellationToken)
            .ConfigureAwait(false);
    }

    /// <summary>Запускает Worker и API отсоединённо: команда возвращается после старта контейнеров.</summary>
    public async Task UpDetachedAsync(IReadOnlyList<string> composeFiles, CancellationToken cancellationToken)
    {
        var files = string.Join(" ", composeFiles.Select(file => $"-f \"{file}\""));
        await RunAsync($"compose {files} up -d --build worker api", cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Ожидает, пока контейнеры сервисов перейдут в состояние Up (ограниченное время).</summary>
    public async Task WaitForServicesAsync(
        IReadOnlyList<string> services,
        TimeSpan budget,
        CancellationToken cancellationToken)
    {
        var deadline = DateTimeOffset.UtcNow + budget;
        var serviceSet = services.ToHashSet(StringComparer.Ordinal);
        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (DateTimeOffset.UtcNow >= deadline)
                throw new TimeoutException($"контейнеры не перешли в состояние Up за {budget.TotalSeconds:0} с.");

            var lines = await RunAsync(
                    $"compose -f \"{options.BaseComposePath}\" ps {string.Join(" ", services)} --format \"{{{{.Service}}}}|{{{{.Status}}}}\"",
                    cancellationToken)
                .ConfigureAwait(false);
            var up = lines
                .Select(line => line.Split('|', 2))
                .Where(parts => parts.Length == 2 && parts[1].Trim().StartsWith("Up", StringComparison.OrdinalIgnoreCase))
                .Select(parts => parts[0].Trim())
                .ToHashSet(StringComparer.Ordinal);
            if (serviceSet.IsSubsetOf(up))
                return;

            await Task.Delay(TimeSpan.FromSeconds(2), cancellationToken).ConfigureAwait(false);
        }
    }

    private static async Task<IReadOnlyList<string>> RunAsync(string arguments, CancellationToken cancellationToken)
    {
        var startInfo = new ProcessStartInfo
        {
            FileName = "docker",
            Arguments = arguments,
            UseShellExecute = false,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            StandardOutputEncoding = Encoding.UTF8,
            StandardErrorEncoding = Encoding.UTF8,
            CreateNoWindow = true,
        };
        using var process = Process.Start(startInfo)
            ?? throw new InvalidOperationException("Не удалось запустить процесс docker.");
        var stdout = ReadAllLinesAsync(process.StandardOutput);
        var stderr = process.StandardError.ReadToEndAsync();
        await process.WaitForExitAsync(cancellationToken).ConfigureAwait(false);

        var lines = await stdout.ConfigureAwait(false);
        var error = await stderr.ConfigureAwait(false);
        if (process.ExitCode != 0)
            throw new InvalidOperationException(
                $"docker {arguments} завершился с кодом {process.ExitCode}. {error.Trim()}");
        return lines;
    }

    private static async Task<IReadOnlyList<string>> ReadAllLinesAsync(StreamReader reader)
    {
        var lines = new List<string>();
        while (await reader.ReadLineAsync().ConfigureAwait(false) is { } line)
            lines.Add(line.Trim());
        return lines;
    }
}
