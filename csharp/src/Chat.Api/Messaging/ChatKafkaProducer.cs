using Confluent.Kafka;
using Microsoft.Extensions.Options;

namespace Chat.Api.Messaging;

/// <summary>Ошибка публикации в Kafka: запись не подтверждена брокером либо истёк таймаут ожидания.</summary>
internal sealed class KafkaPublishException(string message) : Exception(message);

/// <summary>
/// Долгоживущий строковый продюсер записей чата. Запись считается принятой только после подтверждения
/// брокером (acks=all и Status=Persisted); любой сбой или таймаут — <see cref="KafkaPublishException"/>,
/// чтобы обработчик не отвечал 202 без гарантии публикации.
/// </summary>
internal sealed class ChatKafkaProducer : IDisposable
{
    private readonly IProducer<string, string> _producer;
    private readonly int _produceTimeoutSeconds;
    private readonly ILogger<ChatKafkaProducer> _logger;

    public ChatKafkaProducer(IOptions<ApiOptions> options, ILogger<ChatKafkaProducer> logger)
    {
        _produceTimeoutSeconds = options.Value.Kafka.ProduceTimeoutSeconds;
        _logger = logger;
        var config = new ProducerConfig
        {
            BootstrapServers = options.Value.Kafka.BootstrapServers,
            Acks = Acks.All,
            EnableIdempotence = true,
            // Строка-идентификатор для диагностики брокера; разделение клиентов API от внутренних Worker'а.
            ClientId = "chat-api"
        };
        _producer = new ProducerBuilder<string, string>(config).Build();
    }

    public async Task ProduceAsync(string topic, string key, string payload, CancellationToken cancellationToken)
    {
        using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeoutCts.CancelAfter(TimeSpan.FromSeconds(_produceTimeoutSeconds));

        try
        {
            var result = await _producer.ProduceAsync(
                topic, new Message<string, string> { Key = key, Value = payload }, timeoutCts.Token);
            if (result.Status != PersistenceStatus.Persisted)
                throw new KafkaPublishException($"Kafka вернула статус {result.Status} для топика '{topic}'.");

            _logger.LogInformation("Запись опубликована: топик {Topic}, партиция {Partition}, смещение {Offset}.",
                topic, result.Partition, result.Offset);
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            throw new KafkaPublishException(
                $"таймаут публикации ({_produceTimeoutSeconds} с) в топик '{topic}' — брокер не подтвердил запись.");
        }
        catch (KafkaException exception)
        {
            throw new KafkaPublishException($"сбой публикации в топик '{topic}' ({exception.Error.Code}): {exception.Error.Reason}");
        }
    }

    public void Dispose()
    {
        _producer.Flush(TimeSpan.FromSeconds(_produceTimeoutSeconds));
        _producer.Dispose();
    }
}
