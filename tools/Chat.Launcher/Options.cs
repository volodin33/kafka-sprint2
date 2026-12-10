namespace Chat.Launcher;

/// <summary>Корневые параметры стенда из appsettings.json.</summary>
public sealed class StandOptions
{
    public KafkaOptions Kafka { get; set; } = new();

    public CensorshipOptions Censorship { get; set; } = new();

    public List<TopicOptions> Topics { get; set; } = [];
}

public sealed class KafkaOptions
{
    public string BootstrapServers { get; set; } = string.Empty;
}

public sealed class CensorshipOptions
{
    public string DictionaryKey { get; set; } = "dictionary";

    public int InitialVersion { get; set; } = 1;

    public List<string> InitialWords { get; set; } = [];
}

/// <summary>Топик, создаваемый лаунчером при инициализации стенда.</summary>
public sealed class TopicOptions
{
    public string Name { get; set; } = string.Empty;

    public int Partitions { get; set; }

    public bool Compact { get; set; }
}
