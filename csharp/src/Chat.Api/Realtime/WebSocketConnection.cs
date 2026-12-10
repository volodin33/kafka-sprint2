using System.Net.WebSockets;

namespace Chat.Api.Realtime;

/// <summary>
/// Одно подключение получателя. Запись регистрируется в реестре до AcceptWebSocketAsync
/// (reservation), а сокет привязывается AttachSocket сразу после подтверждения апгрейда: запись
/// Kafka, пришедшая в этом окне, должна дождаться сокета в рамках обычного таймаута отправки,
/// а не считаться доставленной «в никуда». Единственный источник состояния сокета — один TCS:
/// pending (привязки ещё нет), успешно опубликованный сокет или null, когда reservation закрыта
/// до привязки. SendAsync и CloseAsync сериализуются семафором: параллельные отправки на одном
/// сокете не поддерживаются протоколом, а закрытие в момент выдачи не должно рвать чужую отправку.
/// Медленный клиент ограничивается таймаутом одной отправки — без очередей и буферизации.
/// </summary>
internal sealed class WebSocketConnection : IDisposable
{
    private readonly SemaphoreSlim _sendGate = new(1, 1);
    private readonly TaskCompletionSource<WebSocket?> _socketReady =
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    public WebSocketConnection(string userId)
    {
        UserId = userId;
    }

    public string UserId { get; }

    /// <summary>Сокет, если привязка состоялась; null — reservation ещё pending или закрыта без сокета.</summary>
    private WebSocket? AttachedSocket =>
        _socketReady.Task.IsCompletedSuccessfully ? _socketReady.Task.Result : null;

    /// <summary>
    /// Привязка сокета после успешного AcceptWebSocketAsync. TrySetResult атомарно выбирает
    /// победителя гонки с Abort/Dispose: непринятый сокет никому не виден и освобождается здесь.
    /// </summary>
    public void AttachSocket(WebSocket socket)
    {
        if (!_socketReady.TrySetResult(socket))
            socket.Dispose();
    }

    /// <summary>
    /// Одна попытка отправить text-фрейм. Сначала в рамках того же таймаута ожидается привязка
    /// сокета (reservation уже видна доставке). false — reservation закрыта до привязки, сокет уже
    /// закрыт, истёк таймаут медленного клиента или разрыв в момент отправки; вызывающая сторона
    /// закрывает и удаляет такое соединение. Внешняя отмена не маскируется под таймаут:
    /// OperationCanceledException уходит вызывающей стороне.
    /// </summary>
    public async Task<bool> TrySendTextAsync(byte[] payload, TimeSpan timeout, CancellationToken cancellationToken)
    {
        using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeoutCts.CancelAfter(timeout);
        try
        {
            var socket = await _socketReady.Task.WaitAsync(timeoutCts.Token);
            if (socket is null || socket.State != WebSocketState.Open)
                return false;

            await _sendGate.WaitAsync(timeoutCts.Token);
            try
            {
                if (socket.State != WebSocketState.Open)
                    return false;
                await socket.SendAsync(payload, WebSocketMessageType.Text, endOfMessage: true, timeoutCts.Token);
                return true;
            }
            finally
            {
                _sendGate.Release();
            }
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            // Таймаут медленного клиента: исчерпан лимит одной отправки, включая ожидание привязки.
            return false;
        }
        catch (Exception exception) when (exception is WebSocketException or ObjectDisposedException or InvalidOperationException)
        {
            // Разрыв, повторная закрытие-последовательность или Dispose в finally эндпоинта — сокет мёртв.
            return false;
        }
    }

    /// <summary>
    /// Немедленный разрыв при остановке хоста или снятии reservation. Атомарно закрывает pending
    /// (ожидающая выдача завершается сразу, а не по таймауту); при уже опубликованном сокете
    /// разрывает именно его.
    /// </summary>
    public void Abort()
    {
        if (_socketReady.TrySetResult(null))
            return;

        try
        {
            AttachedSocket?.Abort();
        }
        catch (ObjectDisposedException)
        {
        }
    }

    /// <summary>
    /// Держит соединение открытым до закрытия клиентом или разрыва; фреймы данных от клиента
    /// игнорируются — команды принимаются только по HTTP. Отвечает close-фреймом на close клиента.
    /// </summary>
    public async Task WaitUntilClosedAsync(CancellationToken requestAborted)
    {
        var socket = AttachedSocket;
        if (socket is null)
            return; // Привязки не было — запись уже закрыта, ждать нечего.

        var buffer = new byte[1024];
        try
        {
            while (true)
            {
                var result = await socket.ReceiveAsync(buffer, requestAborted);
                if (result.MessageType == WebSocketMessageType.Close)
                {
                    await CloseAsync(socket, requestAborted);
                    return;
                }
            }
        }
        catch (OperationCanceledException) when (requestAborted.IsCancellationRequested)
        {
        }
        catch (Exception exception) when (exception is WebSocketException or ObjectDisposedException or InvalidOperationException)
        {
        }
    }

    /// <summary>Эхо close-фрейма в ответ на close клиента: отправляется под тем же семафором, что выдача.</summary>
    private async Task CloseAsync(WebSocket socket, CancellationToken cancellationToken)
    {
        try
        {
            await _sendGate.WaitAsync(cancellationToken);
            try
            {
                if (socket.State is WebSocketState.Open or WebSocketState.CloseReceived)
                    await socket.CloseAsync(WebSocketCloseStatus.NormalClosure, "server shutdown", cancellationToken);
            }
            finally
            {
                _sendGate.Release();
            }
        }
        catch (Exception exception) when (exception is WebSocketException or ObjectDisposedException
            or InvalidOperationException or OperationCanceledException)
        {
            // Закрытие — диагностический жест: любой сбой здесь не должен прерывать остановку хоста.
        }
    }

    /// <summary>
    /// Закрывает pending reservation (in-flight TrySendTextAsync завершается сразу, а не по таймауту)
    /// и освобождает уже опубликованный сокет. SemaphoreSlim намеренно не уничтожаем:
    /// AvailableWaitHandle не используется, unmanaged-ресурсов нет, а Dispose во время чужого
    /// in-flight WaitAsync/SendAsync дал бы недопустимую гонку с ObjectDisposedException. Все
    /// заблокированные операции снимает Abort/Dispose сокета; семафор будет собран GC после того,
    /// как сокет перестанет быть reachable.
    /// </summary>
    public void Dispose()
    {
        if (_socketReady.TrySetResult(null))
            return;

        AttachedSocket?.Dispose();
    }
}