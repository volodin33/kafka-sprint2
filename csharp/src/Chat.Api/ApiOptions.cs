namespace Chat.Api;

/// <summary>
/// Типизированные настройки API: секции "Kafka", "InternalWorker" и "Profiles" из appsettings.json.
/// Значения привязываются через Options и проходят валидацию ValidateOnStart до открытия HTTP-порта.
/// </summary>
public sealed class ApiOptions
{
    public KafkaOptions Kafka { get; set; } = new();

    public InternalWorkerOptions InternalWorker { get; set; } = new();

    public List<ProfileSeedOptions> Profiles { get; set; } = [];

    public sealed class KafkaOptions
    {
        public string? BootstrapServers { get; set; }

        public string? MessagesTopic { get; set; }

        public string? BlockedUsersTopic { get; set; }

        public string? CensorshipRulesTopic { get; set; }

        /// <summary>Выходной топик Worker с разрешёнными сообщениями; потребляется группой доставки WebSocket.</summary>
        public string? FilteredMessagesTopic { get; set; }

        /// <summary>Группа потребителя доставки. Один экземпляр API держит все партиции выходного топика.</summary>
        public string? DeliveryGroupId { get; set; }

        public int ProduceTimeoutSeconds { get; set; } = 10;
    }

    public sealed class InternalWorkerOptions
    {
        /// <summary>Базовый адрес внутреннего HTTP-интерфейса Worker (маршрут /internal/blocks).</summary>
        public string? BaseUrl { get; set; }

        public int TimeoutSeconds { get; set; } = 5;
    }

    /// <summary>Заранее созданный тестовый профиль стенда.</summary>
    public sealed class ProfileSeedOptions
    {
        public string? UserId { get; set; }

        public string? Login { get; set; }

        public string? DisplayName { get; set; }
    }
}
