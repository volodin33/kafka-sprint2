using System.Text.Json;
using Chat.Api.Contracts;
using Chat.Api.Messaging;
using Confluent.Kafka;
using Microsoft.Extensions.Options;

namespace Chat.Api.Application.Censorship;

/// <summary>
/// Фоновый потребитель censorship_rules: держит в памяти последний действительный снимок словаря
/// для GET /admin/censorship-rules. Топик компактируемый и маленький, поэтому группа читает его
/// с начала, а последняя распарсенная запись с ключом dictionary выигрывает.
/// </summary>
internal sealed class CensorshipRulesCache : BackgroundService
{
    private static readonly TimeSpan ConsumeRestartDelay = TimeSpan.FromSeconds(3);

    private readonly IOptions<ApiOptions> _options;
    private readonly ILogger<CensorshipRulesCache> _logger;

    // Ссылка меняется атомарно: читатель видит снимок целиком старой или новой версии.
    private volatile CensorshipRulesSnapshot? _snapshot;

    public CensorshipRulesCache(IOptions<ApiOptions> options, ILogger<CensorshipRulesCache> logger)
    {
        _options = options;
        _logger = logger;
    }

    public CensorshipRulesSnapshot? Current => _snapshot;

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var kafka = _options.Value.Kafka;
        var consumerBuilder = new ConsumerBuilder<string, string>(new ConsumerConfig
        {
            BootstrapServers = kafka.BootstrapServers,
            GroupId = "chat-api-censorship-cache",
            AutoOffsetReset = AutoOffsetReset.Earliest,
            // Снимок живёт только в памяти: при каждом старте топик перечитывается с начала,
            // фиксация смещений не нужна.
            EnableAutoCommit = false,
            AllowAutoCreateTopics = false,
        });
        // Группа могла фиксировать смещения в прежних запусках; позиция назначения всё равно
        // выставляется в начало топика вручную.
        consumerBuilder.SetPartitionsAssignedHandler((_, partitions) =>
            partitions.Select(partition => new TopicPartitionOffset(partition, Offset.Beginning)).ToList());
        using var consumer = consumerBuilder.Build();
        consumer.Subscribe(kafka.CensorshipRulesTopic);
        _logger.LogInformation(
            "Кэш словаря цензуры подписан: топик {Topic}, группа {GroupId}.",
            kafka.CensorshipRulesTopic, "chat-api-censorship-cache");

        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                ConsumeResult<string, string> result;
                try
                {
                    result = consumer.Consume(stoppingToken);
                }
                catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
                {
                    break;
                }
                catch (KafkaException exception)
                {
                    _logger.LogError(exception, "Ошибка потребления censorship_rules; повтор через {Delay} с.",
                        ConsumeRestartDelay.TotalSeconds);
                    await Task.Delay(ConsumeRestartDelay, stoppingToken).ConfigureAwait(false);
                    continue;
                }

                if (result.IsPartitionEOF || result.Message.Key != KafkaContracts.DictionaryKey)
                    continue;

                // Невалидная запись не затирает последний действительный снимок.
                try
                {
                    _snapshot = JsonSerializer.Deserialize<CensorshipRulesSnapshot>(result.Message.Value);
                }
                catch (JsonException exception)
                {
                    _logger.LogError(exception, "Запись словаря censorship_rules не распознана и пропущена.");
                }
            }
        }
        finally
        {
            consumer.Close();
        }
    }
}
