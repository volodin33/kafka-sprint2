namespace Chat.Api.Realtime;

/// <summary>
/// Реестр активных WebSocket-подключений по UserId. Запись может быть reservation без сокета:
/// эндпоинт регистрирует её до AcceptWebSocketAsync и привязывает сокет сразу после подтверждения
/// апгрейда; TrySendTextAsync дождётся привязки в рамках таймаута отправки. Один lock на всю
/// структуру: Add/Remove/снимок взаимно исключают друг друга, поэтому «удалить сокет, увидеть
/// пустой список, удалить ключ» выполняется атомарно — между удалением снимка и удалением ключа
/// не может вклиниться Add, который потерял бы свежий сокет в отсоединённом словаре. Внутри lock
/// только работа со снимком списка; сетевого I/O здесь нет.
/// </summary>
internal sealed class ConnectionRegistry
{
    private readonly object _gate = new();
    private readonly Dictionary<string, List<WebSocketConnection>> _connectionsByUser = new(StringComparer.Ordinal);

    // false — хост останавливается: новые подключения не принимаются, снимок пуст.
    private volatile bool _accepting = true;

    /// <summary>true, пока хост принимает подключения; false с момента AbortAll при остановке.</summary>
    public bool IsAccepting => _accepting;

    public void Add(WebSocketConnection connection)
    {
        lock (_gate)
        {
            if (!_connectionsByUser.TryGetValue(connection.UserId, out var userConnections))
            {
                userConnections = [];
                _connectionsByUser[connection.UserId] = userConnections;
            }
            userConnections.Add(connection);
        }
    }

    public void Remove(WebSocketConnection connection)
    {
        lock (_gate)
        {
            if (_connectionsByUser.TryGetValue(connection.UserId, out var userConnections)
                && userConnections.Remove(connection)
                && userConnections.Count == 0)
            {
                _connectionsByUser.Remove(connection.UserId);
            }
        }
    }

    /// <summary>Снимок активных сокетов получателя; доставка идёт только по этому списку.</summary>
    public IReadOnlyList<WebSocketConnection> GetSnapshot(string userId)
    {
        lock (_gate)
        {
            return _connectionsByUser.TryGetValue(userId, out var userConnections)
                ? userConnections.ToArray()
                : [];
        }
    }

    /// <summary>
    /// Немедленный разрыв всех соединений при остановке хоста. Graceful close-фрейм здесь не ждём:
    /// pending-recv эндпоинта конкурирует с рукопожатием и может зависнуть, а клиент по контракту
    /// переподключается после разрыва. Эндпоинт увидит abort, выполнит finally и освободит сокет.
    ///
    /// Вызывается из ApplicationStopping, до ожидания Kestrel завершения upgraded-запросов: флаг
    /// останова и снимок берутся атомарно под lock, разрыв — вне lock. После этого реестр пуст:
    /// поздний Add эндпоинта отклоняется по IsAccepting, а его finally Remove по очищенному
    /// словарю — безопасный no-op. Повторный вызов (finally потребителя) идемпотентен.
    /// </summary>
    public void AbortAll()
    {
        List<WebSocketConnection> all;
        lock (_gate)
        {
            _accepting = false;
            all = _connectionsByUser.Values.SelectMany(userConnections => userConnections).ToList();
            _connectionsByUser.Clear();
        }

        foreach (var connection in all)
            connection.Abort();
    }
}
