namespace Chat.StreamWorker;

/// <summary>
/// ValueJoiner LeftJoin с GlobalKTable censorship_rules: применяет загруженный снимок словаря к сообщению.
/// Fail-closed: пока в глобальном состоянии нет валидного снимка (записи нет, tombstone или битая запись),
/// сообщение не выпускается. Проверки чистые, без журналирования; исходный текст в диагностику не попадает.
/// </summary>
internal static class MessageCensor
{
    private const int CacheCapacity = 4;

    // Кэш последних разобранных снимков: словарь меняется редко, а готовый HashSet пересобирать
    // на каждую запись не нужно. Доступ только из потока топологии (NumStreamThreads = 1): обновления
    // глобальной таблицы выполняются глобальным потребителем и лишь меняют состояние хранилища,
    // поэтому синхронизация здесь не требуется.
    private static readonly List<KeyValuePair<byte[], CensorshipRules?>> Cache = new(CacheCapacity);

    /// <summary>
    /// Применяет снимок правил к прошедшему блокировки сообщению. Возвращает null (сообщение отбрасывается),
    /// если снимок отсутствует или некорректен, либо если пересобрать JSON не удалось. Иначе возвращает
    /// сообщение с замаскированным текстом и пересобранным JSON (censorship_version = версии снимка).
    /// </summary>
    public static ValidatedChatMessage? Apply(ValidatedChatMessage? message, byte[]? rulesPayload)
    {
        if (message is null)
            return null;

        var rules = ResolveRules(rulesPayload);
        if (rules is null)
            return null;

        var censoredText = rules.Censor(message.MessageText);
        if (!ChatMessageContract.TryBuildCensoredPayload(message.Payload, censoredText, rules.Version, out var payload))
            return null;

        return message with { Payload = payload };
    }

    private static CensorshipRules? ResolveRules(byte[]? payload)
    {
        // Отсутствующая запись (до первого снимка или tombstone) не кэшируется: результат известен сразу.
        if (payload is null)
            return null;

        foreach (var entry in Cache)
        {
            if (payload.AsSpan().SequenceEqual(entry.Key))
                return entry.Value;
        }

        CensorshipRules? rules = CensorshipRules.TryParse(payload, out var parsed) ? parsed : null;

        Cache.Insert(0, new KeyValuePair<byte[], CensorshipRules?>(payload, rules));
        if (Cache.Count > CacheCapacity)
            Cache.RemoveAt(Cache.Count - 1);

        return rules;
    }
}
