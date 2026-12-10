using Streamiz.Kafka.Net;
using Streamiz.Kafka.Net.SerDes;
using Streamiz.Kafka.Net.Stream;
using Streamiz.Kafka.Net.Table;

namespace Chat.StreamWorker;

internal static class ModerationTopology
{
    internal const string BlockStateStoreName = "blocked-users-store";

    internal static Topology Build(
        string inputTopic, string outputTopic, string blockedUsersTopic, string censorshipRulesTopic)
    {
        var topologyBuilder = new StreamBuilder();
        var stringSerdes = new StringSerDes();
        var byteArraySerdes = new ByteArraySerDes();

        // Вход: ключ — компактный JSON-массив в UTF-8, например ["recipient-1","sender-2"]
        // (порядок: получатель, отправитель). StringSerDes сохраняет JSON-строку ключа целиком,
        // байты значения идут в выход без пересериализации. Репартиционирование не требуется:
        // messages и blocked_users разбиты на партиции по одному и тому же сериализованному ключу.
        var messages = topologyBuilder.Stream<string, byte[]>(inputTopic, stringSerdes, byteArraySerdes);

        // Ключ — тот же составной ключ; имя хранилища, RocksDB/changelog и SerDes не меняются.
        var blockedUsers = topologyBuilder.Table<string, BlockState, StringSerDes, JsonSerDes<BlockState>>(
            blockedUsersTopic,
            RocksDb.As<string, BlockState>(BlockStateStoreName).WithLoggingEnabled());

        // Снимок словаря цензуры: GlobalKTable целиком реплицируется в каждый экземпляр, поэтому join
        // подставляет его по постоянному ключу без репартиционирования сообщений. Начальный снимок на
        // чистом стенде публикуется явно; до применения валидного снимка MessageCensor не выпускает сообщения.
        var censorshipRules = topologyBuilder.GlobalTable<string, byte[]>(censorshipRulesTopic, stringSerdes, byteArraySerdes);

        messages
            .MapValues((key, payload, _) => MessageFilter.Validate(key, payload), "validate-chat-message")
            .Filter((_, message, _) => message is not null, "drop-unverifiable-messages")
            .LeftJoin(blockedUsers, (message, blockState) => MessageFilter.ApplyBlock(message, blockState), "check-blocked-users")
            .Filter((_, message, _) => message is not null, "drop-blocked-messages")
            .LeftJoin(
                censorshipRules,
                (_, _) => CensorshipRules.DictionaryKey,
                (message, rulesPayload) => MessageCensor.Apply(message, rulesPayload),
                "apply-censorship")
            .Filter((_, message, _) => message is not null, "drop-uncensored-messages")
            // Предшествующий Filter отбрасывает null; nullable-аннотация Filter этого не переносит в тип потока.
            .Map((_, message, _) => KeyValuePair.Create(message!.RecipientId, message.Payload), "select-recipient-key")
            .To(outputTopic, stringSerdes, byteArraySerdes);

        return topologyBuilder.Build();
    }
}
