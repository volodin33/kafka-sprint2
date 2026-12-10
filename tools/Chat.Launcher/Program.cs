using System.Text;
using Chat.Launcher;
using Microsoft.Extensions.Configuration;

Console.OutputEncoding = Encoding.UTF8;

if (args.Length != 1 || !TryParseKind(args[0], out var kind))
{
    Console.Error.WriteLine("Использование: Chat.Launcher net|java");
    return 2;
}

using var cancel = new CancellationTokenSource();
Console.CancelKeyPress += (_, eventArgs) =>
{
    eventArgs.Cancel = true;
    cancel.Cancel();
};

try
{
    // Конфиг поставляется рядом с Chat.Launcher.exe (при dotnet run — в каталоге сборки).
    var configuration = new ConfigurationBuilder()
        .SetBasePath(AppContext.BaseDirectory)
        .AddJsonFile("appsettings.json", optional: false)
        .Build();
    var options = CreateOptions(kind, configuration);
    Console.WriteLine($"Запуск стенда (Worker {kind.Label()}).");
    await LaunchAsync(options, cancel.Token).ConfigureAwait(false);
    Console.WriteLine($"Стенд запущен с Worker {kind.Label()}.");
    Console.WriteLine($"Веб-клиент: {Hyperlink("http://127.0.0.1:5080/")}");
    Console.WriteLine("Лаунчер завершил работу; остановка стенда: docker compose -f csharp/compose.yaml stop");
    return 0;
}
catch (OperationCanceledException) when (cancel.IsCancellationRequested)
{
    Console.Error.WriteLine("Отменено.");
    return 130;
}
catch (Exception exception)
{
    Console.Error.WriteLine($"Ошибка: {exception.Message}");
    return 1;
}

static bool TryParseKind(string argument, out WorkerKind kind)
{
    if (string.Equals(argument, "net", StringComparison.OrdinalIgnoreCase))
    {
        kind = WorkerKind.Net;
        return true;
    }

    if (string.Equals(argument, "java", StringComparison.OrdinalIgnoreCase))
    {
        kind = WorkerKind.Java;
        return true;
    }

    kind = WorkerKind.Net;
    return false;
}

static LauncherOptions CreateOptions(WorkerKind kind, IConfiguration configuration)
{
    var stand = configuration.Get<StandOptions>()
        ?? throw new InvalidOperationException("Не удалось прочитать параметры стенда из appsettings.json.");
    if (string.IsNullOrWhiteSpace(stand.Kafka.BootstrapServers))
        throw new InvalidOperationException("В appsettings.json не задан Kafka:BootstrapServers.");
    if (stand.Topics.Count == 0
        || stand.Topics.Any(topic => string.IsNullOrWhiteSpace(topic.Name) || topic.Partitions <= 0))
        throw new InvalidOperationException("В appsettings.json задан некорректный список Topics.");

    return new LauncherOptions
    {
        Kind = kind,
        RepoRoot = ResolveRepoRoot(),
        Stand = Microsoft.Extensions.Options.Options.Create(stand),
    };
}

static async Task LaunchAsync(LauncherOptions options, CancellationToken cancellationToken)
{
    var compose = new DockerCompose(options);
    var worker = await compose.InspectWorkerAsync(cancellationToken).ConfigureAwait(false);

    // Одновременно работает только один Worker: чужой останавливаем до запуска стенда.
    // Смещения и состояние каждая реализация ведёт самостоятельно.
    if (worker is { Running: true } && WorkerKindExtensions.FromImage(worker.Image) != options.Kind)
    {
        Console.WriteLine($"Остановка Worker {WorkerKindExtensions.FromImage(worker.Image).Label()}.");
        await compose.StopWorkerAsync(cancellationToken).ConfigureAwait(false);
    }

    // Порядок запуска: Kafka, ожидание брокера и топики, затем Worker и API.
    Console.WriteLine("Запуск Kafka.");
    await compose.StartKafkaAsync(cancellationToken).ConfigureAwait(false);
    Console.WriteLine("Ожидание готовности Kafka и инициализация топиков.");
    await using var kafka = await KafkaInitializer.ConnectAsync(options.Stand.Value.Kafka.BootstrapServers, cancellationToken)
        .ConfigureAwait(false);
    await kafka.InitializeAsync(options.Stand, cancellationToken).ConfigureAwait(false);

    Console.WriteLine("Сборка и запуск контейнеров Worker и API.");
    await compose.UpDetachedAsync(options.ComposeFiles, cancellationToken).ConfigureAwait(false);
    Console.WriteLine("Ожидание готовности сервисов.");
    await compose.WaitForServicesAsync(["worker", "api"], TimeSpan.FromSeconds(120), cancellationToken).ConfigureAwait(false);
}

static string ResolveRepoRoot()
{
    // Опубликованный Chat.Launcher.exe лежит в корне проекта; при запуске через
    // dotnet run сборка расположена глубже — поднимаемся от расположения сборки,
    // чтобы рабочий каталог запуска не влиял на поиск.
    var directory = new DirectoryInfo(AppContext.BaseDirectory);
    while (directory is not null)
    {
        if (File.Exists(Path.Combine(directory.FullName, "csharp", "compose.yaml")))
            return directory.FullName;
        directory = directory.Parent;
    }

    throw new InvalidOperationException("не найден корень проекта (маркер csharp/compose.yaml) относительно Chat.Launcher.");
}

// OSC 8: кликабельная ссылка в Windows Terminal; консоли без поддержки показывают обычный текст.
static string Hyperlink(string url) => $"\x1b]8;;{url}\x1b\\{url}\x1b]8;;\x1b\\";
