using System.Text.Json;

namespace Chat.Api.Messaging;

/// <summary>
/// Согласованные с Worker ключи и сериализация записей Kafka.
/// Ключ сообщений и блокировок — канонический компактный JSON-массив ["&lt;получатель&gt;","&lt;отправитель&gt;"]
/// с настройками System.Text.Json по умолчанию: обе стороны используют один алгоритм (модульная развилка
/// дефолтного партиционера Kafka по байтам ключа), поэтому пара падает в одну и ту же партицию обоих топиков.
/// Ключ словаря цензуры — постоянный UTF-8 ключ <see cref="DictionaryKey"/> (совпадает с CensorshipRules в Worker).
/// </summary>
internal static class KafkaContracts
{
    public const string DictionaryKey = "dictionary";

    public static string PairKey(string recipientId, string senderId)
        => JsonSerializer.Serialize(new[] { recipientId, senderId });
}
