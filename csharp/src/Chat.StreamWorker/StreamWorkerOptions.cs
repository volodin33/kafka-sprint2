using Microsoft.Extensions.Options;

namespace Chat.StreamWorker;

/// <summary>
/// Типизированные настройки Worker: секции "Kafka" и "Worker" из appsettings.json.
/// Значения привязываются через Options и проходят валидацию ValidateOnStart до подключения к Kafka.
/// </summary>
public sealed class StreamWorkerOptions
{
    public KafkaOptions Kafka { get; set; } = new();

    public WorkerOptions Worker { get; set; } = new();

    public InternalBlocksOptions InternalBlocks { get; set; } = new();

    /// <summary>
    /// Адрес прослушивания внутреннего приватного маршрута чтения блокировок.
    /// По умолчанию — loopback; для общего Compose адрес задаётся конфигурацией (в т.ч. env-переопределением).
    /// </summary>
    public sealed class InternalBlocksOptions
    {
        internal const string DefaultListenUrl = "http://127.0.0.1:5081";

        public string ListenUrl { get; set; } = DefaultListenUrl;
    }

    public sealed class KafkaOptions
    {
        public string? BootstrapServers { get; set; }

        public string? ApplicationId { get; set; }

        public string? InputTopic { get; set; }

        public string? OutputTopic { get; set; }

        public string BlockedUsersTopic { get; set; } = "blocked_users";

        public string CensorshipRulesTopic { get; set; } = "censorship_rules";
    }

    public sealed class WorkerOptions
    {
        public string StateDirectory { get; set; } = "state";

        public int ShutdownTimeoutSeconds { get; set; }
    }
}

/// <summary>
/// Проверяет связанные и диапазонные значения до запуска фоновых служб.
/// Сообщения сохраняют имена ключей конфигурации, чтобы ошибка указывала на место исправления.
/// </summary>
internal sealed class StreamWorkerOptionsValidator : IValidateOptions<StreamWorkerOptions>
{
    // HostOptions.ShutdownTimeout используется в CancellationTokenSource.CancelAfter.
    private const double MaxDelayMs = uint.MaxValue - 1;

    public ValidateOptionsResult Validate(string? name, StreamWorkerOptions options)
    {
        var errors = new List<string>();

        Required(options.Kafka.ApplicationId, "Kafka:ApplicationId", errors);
        var inputTopic = Required(options.Kafka.InputTopic, "Kafka:InputTopic", errors);
        var outputTopic = Required(options.Kafka.OutputTopic, "Kafka:OutputTopic", errors);
        var blockedUsersTopic = Required(options.Kafka.BlockedUsersTopic, "Kafka:BlockedUsersTopic", errors);
        var censorshipRulesTopic = Required(options.Kafka.CensorshipRulesTopic, "Kafka:CensorshipRulesTopic", errors);
        Required(options.Kafka.BootstrapServers, "Kafka:BootstrapServers", errors);
        Required(options.Worker.StateDirectory, "Worker:StateDirectory", errors);

        if (!IsValidListenUrl(options.InternalBlocks?.ListenUrl))
            errors.Add("InternalBlocks:ListenUrl (требуется абсолютный http/https URL вида http://host:port без query и fragment)");

        if (options.Worker.ShutdownTimeoutSeconds <= 0)
            errors.Add("Worker:ShutdownTimeoutSeconds (должен быть > 0)");
        else if (TimeSpan.FromSeconds(options.Worker.ShutdownTimeoutSeconds).TotalMilliseconds > MaxDelayMs)
            errors.Add("Worker:ShutdownTimeoutSeconds (слишком велик для таймаута остановки)");

        if (inputTopic.Length > 0 && string.Equals(inputTopic, outputTopic, StringComparison.Ordinal))
            errors.Add($"Kafka:InputTopic и Kafka:OutputTopic совпадают ({inputTopic}) — ретрансляция в тот же топик вызовет feedback loop");

        if (blockedUsersTopic.Length > 0 && (string.Equals(blockedUsersTopic, inputTopic, StringComparison.Ordinal)
            || string.Equals(blockedUsersTopic, outputTopic, StringComparison.Ordinal)))
            errors.Add("Kafka:BlockedUsersTopic должен отличаться от Kafka:InputTopic и Kafka:OutputTopic");

        if (censorshipRulesTopic.Length > 0 && (string.Equals(censorshipRulesTopic, inputTopic, StringComparison.Ordinal)
            || string.Equals(censorshipRulesTopic, outputTopic, StringComparison.Ordinal)
            || string.Equals(censorshipRulesTopic, blockedUsersTopic, StringComparison.Ordinal)))
            errors.Add("Kafka:CensorshipRulesTopic должен отличаться от Kafka:InputTopic, Kafka:OutputTopic и Kafka:BlockedUsersTopic");

        return errors.Count > 0
            ? ValidateOptionsResult.Fail($"appsettings.json содержит неверные значения: {string.Join(", ", errors)}. Запуск отклонён до подключения к Kafka.")
            : ValidateOptionsResult.Success;
    }

    private static string Required(string? value, string name, List<string> errors)
    {
        if (string.IsNullOrWhiteSpace(value))
        {
            errors.Add(name);
            return string.Empty;
        }

        return value.Trim();
    }

    private static bool IsValidListenUrl(string? value)
    {
        if (string.IsNullOrWhiteSpace(value))
            return false;

        if (!Uri.TryCreate(value.Trim(), UriKind.Absolute, out var uri))
            return false;

        return (uri.Scheme == Uri.UriSchemeHttp || uri.Scheme == Uri.UriSchemeHttps)
            && string.IsNullOrEmpty(uri.Query)
            && string.IsNullOrEmpty(uri.Fragment)
            && (string.IsNullOrEmpty(uri.AbsolutePath) || string.Equals(uri.AbsolutePath, "/", StringComparison.Ordinal));
    }
}
