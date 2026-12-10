using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Microsoft.Extensions.Options;
using System.Text.Json;

namespace Chat.Launcher;

/// <summary>
/// Создание топиков стенда и первоначальное заполнение словаря цензуры.
/// Идемпотентно: существующие топики и ранее опубликованный словарь не изменяются.
/// </summary>
internal sealed class KafkaInitializer : IAsyncDisposable
{
    private const string DictionaryTopic = "censorship_rules";

    // Внутренние сообщения librdkafka (повторные попытки подключения к ещё не поднявшемуся
    // брокеру и т.п.) пользователю не показываем: сбои доходят через исключения
    // и собственные сообщения лаунчера, а «Disconnected: connection closed by peer»
    // при старте стенда — штатная ситуация.
    private static readonly Action<IClient, LogMessage> IgnoreKafkaLogs = (_, _) => { };

    private static readonly TimeSpan RequestTimeout = TimeSpan.FromSeconds(15);
    private static readonly TimeSpan BrokerWaitBudget = TimeSpan.FromSeconds(90);
    private static readonly TimeSpan DictionaryWaitBudget = TimeSpan.FromSeconds(60);

    private readonly IAdminClient _admin;
    private readonly IProducer<string, string> _producer;
    private readonly IConsumer<Ignore, Ignore> _consumer;

    private KafkaInitializer(
        IAdminClient admin,
        IProducer<string, string> producer,
        IConsumer<Ignore, Ignore> consumer)
    {
        _admin = admin;
        _producer = producer;
        _consumer = consumer;
    }

    /// <summary>Подключается к брокеру, ожидая его доступности: контейнер Kafka только стартует.</summary>
    public static async Task<KafkaInitializer> ConnectAsync(string bootstrapServers, CancellationToken cancellationToken)
    {
        var deadline = DateTimeOffset.UtcNow + BrokerWaitBudget;
        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = bootstrapServers })
                .SetLogHandler(IgnoreKafkaLogs)
                .Build();
            try
            {
                admin.GetMetadata(RequestTimeout);
                var producer = new ProducerBuilder<string, string>(
                    new ProducerConfig { BootstrapServers = bootstrapServers, Acks = Acks.All })
                    .SetLogHandler(IgnoreKafkaLogs)
                    .Build();
                // Потребитель не подписывается на топики: group.id требует librdkafka,
                // нужен только для чтения конечного сдвига словаря.
                var consumer = new ConsumerBuilder<Ignore, Ignore>(
                    new ConsumerConfig { BootstrapServers = bootstrapServers, GroupId = "chat-launcher" })
                    .SetLogHandler(IgnoreKafkaLogs)
                    .Build();
                return new KafkaInitializer(admin, producer, consumer);
            }
            catch (KafkaException)
            {
                admin.Dispose();
                if (DateTimeOffset.UtcNow >= deadline)
                    throw new TimeoutException($"Kafka не стала доступна за {BrokerWaitBudget.TotalSeconds:0} с.");
                await Task.Delay(TimeSpan.FromSeconds(2), cancellationToken).ConfigureAwait(false);
            }
        }
    }

    public async Task InitializeAsync(IOptions<StandOptions> stand, CancellationToken cancellationToken)
    {
        var options = stand.Value;
        await CreateTopicsAsync(options.Topics, cancellationToken).ConfigureAwait(false);
        await InitializeDictionaryAsync(options, cancellationToken).ConfigureAwait(false);
        Console.WriteLine("Топики Kafka готовы.");
    }

    private async Task CreateTopicsAsync(
        IReadOnlyList<TopicOptions> topics,
        CancellationToken cancellationToken)
    {
        var specifications = topics.Select(topic => new TopicSpecification
        {
            Name = topic.Name,
            NumPartitions = topic.Partitions,
            ReplicationFactor = 1,
            Configs = topic.Compact ? new Dictionary<string, string> { ["cleanup.policy"] = "compact" } : null,
        }).ToArray();

        try
        {
            await _admin.CreateTopicsAsync(specifications, new CreateTopicsOptions { RequestTimeout = RequestTimeout })
                .WaitAsync(cancellationToken)
                .ConfigureAwait(false);
        }
        catch (CreateTopicsException exception)
        {
            // Идемпотентность: созданные ранее топики не являются ошибкой.
            if (exception.Results.All(result => result.Error is { Code: ErrorCode.NoError } or { Code: ErrorCode.TopicAlreadyExists }))
                return;
            throw;
        }
    }

    private async Task InitializeDictionaryAsync(StandOptions options, CancellationToken cancellationToken)
    {
        var deadline = DateTimeOffset.UtcNow + DictionaryWaitBudget;
        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();
            try
            {
                // Ненулевой конечный сдвиг означает, что снимок публиковался; он же переживает компактификацию.
                var endOffset = await Task.Run(
                        () => _consumer.QueryWatermarkOffsets(
                            new TopicPartition(DictionaryTopic, new Partition(0)), RequestTimeout).High,
                        cancellationToken)
                    .ConfigureAwait(false);
                if (endOffset > 0)
                {
                    Console.WriteLine("Существующий словарь цензуры сохранён.");
                    return;
                }

                var censorship = options.Censorship;
                var snapshot = JsonSerializer.Serialize(new DictionarySnapshot(censorship.InitialVersion, censorship.InitialWords.ToArray()));
                await _producer.ProduceAsync(
                        DictionaryTopic,
                        new Message<string, string> { Key = censorship.DictionaryKey, Value = snapshot },
                        cancellationToken)
                    .ConfigureAwait(false);
                Console.WriteLine("Тестовый словарь цензуры v1 инициализирован.");
                return;
            }
            catch (KafkaException exception)
            {
                // Топик только что создан: чтение сдвига и публикация ждут избрания лидера.
                if (exception.Error.Code is not (ErrorCode.NotLeaderForPartition or ErrorCode.LeaderNotAvailable
                    or ErrorCode.UnknownTopicOrPart) || DateTimeOffset.UtcNow >= deadline)
                    throw;
                await Task.Delay(TimeSpan.FromSeconds(2), cancellationToken).ConfigureAwait(false);
            }
        }
    }

    public ValueTask DisposeAsync()
    {
        _producer.Dispose();
        _consumer.Dispose();
        _admin.Dispose();
        return ValueTask.CompletedTask;
    }

    // Имена свойств совпадают с контрактом снимка словаря.
    private sealed record DictionarySnapshot(int version, string[] words);
}
