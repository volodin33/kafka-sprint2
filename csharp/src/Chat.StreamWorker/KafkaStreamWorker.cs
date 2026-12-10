using Confluent.Kafka;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Streamiz.Kafka.Net;
using Streamiz.Kafka.Net.SerDes;
using Streamiz.Kafka.Net.State;

namespace Chat.StreamWorker;

internal sealed class KafkaStreamWorker(
    IOptions<StreamWorkerOptions> options,
    ILoggerFactory loggerFactory,
    ILogger<KafkaStreamWorker> logger,
    IHostApplicationLifetime lifetime)
    : BackgroundService
{
    private readonly StreamWorkerOptions _options = options.Value;
    // Ссылка сохраняется, пока остановка Streamiz не подтверждена.
    private volatile KafkaStream? _stream;

    internal IReadOnlyKeyValueStore<string, BlockState>? GetBlockStore() =>
        lifetime.ApplicationStopping.IsCancellationRequested
            ? null
            : _stream?.Store(StoreQueryParameters.FromNameAndType(
                ModerationTopology.BlockStateStoreName, QueryableStoreTypes.KeyValueStore<string, BlockState>()));

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        // Kestrel может отказать при привязке порта. До ApplicationStarted у процесса
        // нет потоков Streamiz, которые пришлось бы останавливать после такого отказа.
        using (var startup = CancellationTokenSource.CreateLinkedTokenSource(lifetime.ApplicationStarted, stoppingToken))
            await Task.Delay(Timeout.InfiniteTimeSpan, startup.Token).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);

        if (stoppingToken.IsCancellationRequested || lifetime.ApplicationStopping.IsCancellationRequested)
            return;

        KafkaStream? stream = null;
        try
        {
            stream = CreateStream();
            _stream = stream;
            await RunStreamAsync(stream, stoppingToken);
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            // Штатное завершение после запроса остановки хоста.
        }
        catch (Exception exception)
        {
            Environment.ExitCode = 1;
            logger.LogError(exception, "{ApplicationId}: {Failure}", _options.Kafka.ApplicationId, exception.Message);
            lifetime.StopApplication();
        }
        finally
        {
            if (stream is not null)
                await DisposeStreamAsync(stream);
        }
    }

    public override async Task StopAsync(CancellationToken cancellationToken)
    {
        await base.StopAsync(cancellationToken);

        // Если Dispose отказал до остановки потоков, завершение задачи Worker
        // ещё не означает завершения процесса. Ждём оставшийся срок хоста.
        if (_stream is not null)
            await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);

        if (cancellationToken.IsCancellationRequested && (ExecuteTask is { IsCompleted: false } || _stream is not null))
        {
            // При зависании Streamiz foreground-потоки могут удерживать процесс после выхода из Main.
            AbortProcess($"{_options.Kafka.ApplicationId}: истёк общий срок остановки хоста "
                + $"({_options.Worker.ShutdownTimeoutSeconds} с). KafkaStream ещё не завершился.");
        }
    }

    private KafkaStream CreateStream()
    {
        var kafka = _options.Kafka;
        var config = new StreamConfig<ByteArraySerDes, ByteArraySerDes>
        {
            ApplicationId = kafka.ApplicationId!.Trim(),
            BootstrapServers = kafka.BootstrapServers!.Trim(),
            StateDir = Path.GetFullPath(_options.Worker.StateDirectory.Trim(), AppContext.BaseDirectory),
            AutoOffsetReset = AutoOffsetReset.Earliest,
            AllowAutoCreateTopics = false,
            Guarantee = ProcessingGuarantee.AT_LEAST_ONCE,
            Logger = loggerFactory
        };
        var topology = ModerationTopology.Build(kafka.InputTopic!.Trim(), kafka.OutputTopic!.Trim(),
            kafka.BlockedUsersTopic.Trim(), kafka.CensorshipRulesTopic.Trim());
        logger.LogInformation("{ApplicationId}: топология обработки:\n{TopologyDescription}", config.ApplicationId, topology.Describe());
        return new KafkaStream(topology, config);
    }

    private async Task RunStreamAsync(KafkaStream stream, CancellationToken stoppingToken)
    {
        var failed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        stream.StateChanged += (_, state) =>
        {
            if (state == KafkaStream.State.ERROR)
                failed.TrySetResult();
            else if (state == KafkaStream.State.NOT_RUNNING)
                _stream = null;
        };

        var kafka = _options.Kafka;
        // Streamiz 1.8.2 вызывает Dispose синхронно из callback переданного в StartAsync
        // токена. У потока один владелец, поэтому отмена применяется только к нашему ожиданию.
        await stream.StartAsync();
        logger.LogInformation(
            "{ApplicationId}: запуск, bootstrap-серверы = {BootstrapServers}, схема {InputTopic} -> {OutputTopic} (блокировки {BlockedUsersTopic}, цензура {CensorshipRulesTopic}).",
            kafka.ApplicationId, kafka.BootstrapServers, kafka.InputTopic, kafka.OutputTopic, kafka.BlockedUsersTopic, kafka.CensorshipRulesTopic);

        await failed.Task.WaitAsync(stoppingToken);
        throw new InvalidOperationException($"поток перешёл в состояние ERROR. Проверьте доступность Kafka "
            + $"({kafka.BootstrapServers}) и топики {kafka.InputTopic}/{kafka.OutputTopic}/{kafka.BlockedUsersTopic}/{kafka.CensorshipRulesTopic}.");
    }

    private async Task DisposeStreamAsync(KafkaStream stream)
    {
        try
        {
            await Task.Run(stream.Dispose);
        }
        catch (Exception exception)
        {
            Environment.ExitCode = 1;
            logger.LogError(exception, "{ApplicationId}: ошибка при освобождении KafkaStream.", _options.Kafka.ApplicationId);
            return;
        }

        logger.LogInformation("{ApplicationId}: вызов Dispose KafkaStream завершён.", _options.Kafka.ApplicationId);
    }

    private static void AbortProcess(string message)
    {
        try
        {
            Console.Error.WriteLine(message);
        }
        finally
        {
            Environment.Exit(1);
        }
    }
}
