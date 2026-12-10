using Chat.Api.Messaging;
using Confluent.Kafka;
using Microsoft.Extensions.Options;

namespace Chat.Api.Realtime;

/// <summary>
/// Фоновый потребитель filtered_messages: одна запись Kafka — одна попытка онлайн-доставки WebSocket
/// адресату. Offset фиксируется вручную после каждой попытки, включая «получателя нет в сети» и
/// отклонённые записи; автофиксация отключена, ошибки commit журналируются, а не проглатываются.
///
/// Семантика смещений: новая группа стартует с высшей watermark (Latest), стабильная возобновляет с
/// зафиксированных смещений, поэтому перезапуск API не повторяет и не теряет обработанные записи.
/// Стартовые позиции назначаются явно при получении партиций — до этого момента /ws отвечает 503,
/// чтобы клиент не успел подключиться в окно, где запись Kafka ещё может оказаться до стартовой
/// позиции и быть пропущена. При сбое после попытки доставки возможен повтор — гарантия
/// at-least-once в пределах онлайн-доставки.
/// </summary>
internal sealed class FilteredMessagesDeliveryService : BackgroundService
{
    private static readonly TimeSpan SendTimeout = TimeSpan.FromSeconds(10);
    private static readonly TimeSpan ConsumeRestartDelay = TimeSpan.FromSeconds(3);
    private static readonly TimeSpan OffsetQueryTimeout = TimeSpan.FromSeconds(10);

    private readonly IOptions<ApiOptions> _options;
    private readonly ConnectionRegistry _connections;
    private readonly ILogger<FilteredMessagesDeliveryService> _logger;

    // Готовность доставки: партиции назначены и для каждой явно задана стартовая позиция.
    // Волатильный флаг меняется в обработчиках rebalance (поток Consume) и finally остановки.
    private volatile bool _ready;

    public FilteredMessagesDeliveryService(
        IOptions<ApiOptions> options,
        ConnectionRegistry connections,
        ILogger<FilteredMessagesDeliveryService> logger)
    {
        _options = options;
        _connections = connections;
        _logger = logger;
    }

    /// <summary>true, когда потребитель назначил партиции и стартовые позиции установлены.</summary>
    public bool IsReady => _ready;

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var kafka = _options.Value.Kafka;
        using var consumer = CreateConsumer(kafka);
        consumer.Subscribe(kafka.FilteredMessagesTopic);
        _logger.LogInformation(
            "Потребитель доставки подписан: топик {Topic}, группа {GroupId}.", kafka.FilteredMessagesTopic, kafka.DeliveryGroupId);

        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                ConsumeResult<string, byte[]> result;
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
                    RecoverConsumption(consumer, kafka.FilteredMessagesTopic, exception);

                    try
                    {
                        await Task.Delay(ConsumeRestartDelay, stoppingToken);
                    }
                    catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
                    {
                        break;
                    }
                    continue;
                }

                if (result.IsPartitionEOF)
                    continue;

                await DeliverAsync(result, stoppingToken);

                try
                {
                    consumer.Commit(result);
                }
                catch (KafkaException exception)
                {
                    // Смещение не зафиксировано: после перезапуска запись будет обработана повторно (at-least-once).
                    // Следующий успешный commit перекроет и её, поэтому цикл продолжается.
                    _logger.LogError(exception,
                        "Не удалось зафиксировать смещение {Topic} партиция {Partition} смещение {Offset}.",
                        result.Topic, result.Partition, result.Offset);
                }
            }
        }
        finally
        {
            _ready = false;
            try
            {
                consumer.Close();
            }
            catch (KafkaException exception)
            {
                _logger.LogError(exception, "Ошибка закрытия потребителя доставки.");
            }

            _connections.AbortAll();
        }
    }

    private IConsumer<string, byte[]> CreateConsumer(ApiOptions.KafkaOptions kafka)
    {
        var config = new ConsumerConfig
        {
            BootstrapServers = kafka.BootstrapServers,
            GroupId = kafka.DeliveryGroupId,
            // Позиция хранится локально до явного Commit после обработки записи.
            EnableAutoCommit = false,
            EnableAutoOffsetStore = false,
            AutoOffsetReset = AutoOffsetReset.Latest,
            ClientId = "chat-api-delivery"
        };

        var consumerBuilder = new ConsumerBuilder<string, byte[]>(config);
        consumerBuilder.SetPartitionsAssignedHandler(AssignWithExplicitStartPositions);
        consumerBuilder.SetPartitionsRevokedHandler((_, partitions) =>
        {
            _ready = false;
            _logger.LogInformation(
                "Партиции доставки отозваны ({Partitions}); доставка не готова до следующего назначения.",
                string.Join(", ", partitions.Select(partition => partition.ToString())));
        });
        return consumerBuilder.Build();
    }

    private void RecoverConsumption(IConsumer<string, byte[]> consumer, string? topic, KafkaException exception)
    {
        // Недоступность брокера не считается успехом: ошибка видна в журнале, чтение повторяется.
        _logger.LogError(exception,
            "Сбой чтения {Topic}: повтор через {Delay}. Доставка остановлена, HTTP API продолжает работать.",
            topic, ConsumeRestartDelay);

        if (exception.Error.Code == ErrorCode.Local_Application)
        {
            // Отказ обработчика назначения (например, транзиентный сбой Committed):
            // librdkafka отозвал назначение, а повторный Consume сам по себе новый ребаланс
            // не инициирует. Переподписка форсирует ребаланс — обработчик выполнится заново;
            // до успешного назначения /ws держит 503 (неподтверждённый снимок не пропускаем).
            try
            {
                consumer.Unsubscribe();
                consumer.Subscribe(topic);
                _logger.LogInformation("Подписка {Topic} восстановлена после отказа назначения; ожидается ребаланс.",
                    topic);
            }
            catch (KafkaException subscribeException)
            {
                _logger.LogError(subscribeException, "Не удалось восстановить подписку {Topic}.", topic);
            }
        }
    }

    /// <summary>
    /// Назначение партиций со стартовыми позициями, заданными явно: зафиксированное смещение для
    /// стабильной группы, высшая watermark для новой группы без снимка. Пока позиции не назначены,
    /// запись Kafka может оказаться до стартовой точки и быть пропущена, поэтому /ws держит 503
    /// до завершения этого обработчика.
    ///
    /// Committed по документации Confluent.Kafka возвращает запись для каждой партиции и Offset.Unset,
    /// если снимка нет — Unset здесь не «конец топика», а сигнал запросить числовой High watermark.
    /// Считаются только валидные неотрицательные смещения. Исключение Committed/QueryWatermarkOffsets
    /// не прячется и не трактуется как пустой результат: оно роняет обработчик, librdkafka отзывает
    /// назначение, /ws остаётся на 503, а цикл Consume восстанавливает подписку — обработчик
    /// выполнится заново при следующем ребалансе.
    /// </summary>
    private List<TopicPartitionOffset> AssignWithExplicitStartPositions(
        IConsumer<string, byte[]> consumer, List<TopicPartition> partitions)
    {
        _ready = false;

        var committed = consumer.Committed(partitions, OffsetQueryTimeout) ?? [];
        var committedPositions = new Dictionary<(string Topic, int Partition), Offset>();
        foreach (var position in committed)
            committedPositions[(position.Topic, position.Partition.Value)] = position.Offset;

        var assigned = new List<TopicPartitionOffset>(partitions.Count);
        foreach (var partition in partitions)
        {
            var offset = committedPositions.TryGetValue((partition.Topic, partition.Partition.Value), out var committedOffset)
                         && committedOffset.Value >= 0
                ? committedOffset
                : consumer.QueryWatermarkOffsets(partition, OffsetQueryTimeout).High;

            assigned.Add(new TopicPartitionOffset(partition, offset));
        }

        _ready = true;
        _logger.LogInformation(
            "Доставка готова: партиции назначены со стартовыми позициями {Positions}.",
            string.Join(", ", assigned.Select(position => $"{position.Partition.Value}@{position.Offset}")));
        return assigned;
    }

    /// <summary>
    /// Попытка доставки: сверка ключа с recipient_id, выбор сокетов только адресата, изоляция сбоя
    /// одного сокета от остальных и от consumer-цикла. Отсутствие онлайн-сокетов по контракту
    /// не является ошибкой: запись просто не доставляется.
    /// </summary>
    private async Task DeliverAsync(ConsumeResult<string, byte[]> result, CancellationToken cancellationToken)
    {
        if (result.Message.Value is null
            || !FilteredMessageContract.TryValidatePayload(result.Message.Value, out var recipientId))
        {
            _logger.LogWarning(
                "Запись пропущена: {Topic} партиция {Partition} смещение {Offset} не прошла проверку контракта (malformed).",
                result.Topic, result.Partition, result.Offset);
            return;
        }

        if (!string.Equals(result.Message.Key, recipientId, StringComparison.Ordinal))
        {
            _logger.LogWarning(
                "Запись пропущена: {Topic} партиция {Partition} смещение {Offset} — ключ не совпадает с recipient_id полезной нагрузки.",
                result.Topic, result.Partition, result.Offset);
            return;
        }

        var sockets = _connections.GetSnapshot(recipientId);
        if (sockets.Count == 0)
        {
            _logger.LogDebug(
                "Получатель {UserId} не в сети: {Topic} партиция {Partition} смещение {Offset} не доставлено (по контракту смещение фиксируется).",
                recipientId, result.Topic, result.Partition, result.Offset);
            return;
        }

        foreach (var socket in sockets)
        {
            var delivered = await socket.TrySendTextAsync(result.Message.Value, SendTimeout, cancellationToken);
            if (delivered)
                continue;

            _connections.Remove(socket);
            socket.Abort();
            _logger.LogDebug(
                "Сокет получателя {UserId} закрыт или завис: запись {Topic} партиция {Partition} смещение {Offset} не доставлена.",
                recipientId, result.Topic, result.Partition, result.Offset);
        }
    }
}
