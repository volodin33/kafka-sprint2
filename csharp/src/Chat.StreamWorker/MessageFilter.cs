namespace Chat.StreamWorker;

/// <summary>
/// Модерация входного сообщения: сверка пары «получатель, отправитель» ключа с JSON и применение блокировки.
/// Проверки чистые, без побочных эффектов и журналирования; непроверяемые сообщения отбрасываются
/// (публикация в обход блокировки недопустима), исходный текст в диагностику не попадает.
/// </summary>
internal static class MessageFilter
{
    /// <summary>
    /// Проверяет ключ и JSON сообщения. Возвращает null, если сообщение нельзя безопасно модерировать:
    /// отсутствующий или неканонический ключ, некорректный JSON (синтаксис, битый UTF-8, дубли полей,
    /// недопустимый Unicode в строках), пустые user_id/recipient_id, отсутствующий или не строковый message,
    /// рассогласование пары ключа с полями JSON. Байты JSON не пересериализуются.
    /// </summary>
    public static ValidatedChatMessage? Validate(string? key, byte[]? payload)
    {
        if (payload is null || payload.Length == 0)
            return null;

        if (!ChatMessageContract.TryParseKey(key, out var pair))
            return null;

        if (!ChatMessageContract.TryParsePayload(payload, out var fields))
            return null;

        if (!string.Equals(pair.Recipient, fields.RecipientId, StringComparison.Ordinal)
            || !string.Equals(pair.Sender, fields.UserId, StringComparison.Ordinal))
            return null;

        return new ValidatedChatMessage(fields.RecipientId, fields.MessageText, payload);
    }

    /// <summary>
    /// LeftJoin KStream–KTable по составному ключу: отсутствие записи или is_blocked=false пропускает
    /// сообщение дальше, is_blocked=true отбрасывает его. Null значение стрима недостижимо после Filter,
    /// контракт допускает его для совместимости с сигнатурой join.
    /// </summary>
    public static ValidatedChatMessage? ApplyBlock(ValidatedChatMessage? message, BlockState? blockState)
        => message is null || blockState is { IsBlocked: true } ? null : message;
}
