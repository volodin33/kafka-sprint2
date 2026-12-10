namespace Chat.Api.Application.WebSockets;

/// <summary>
/// Итог обработки WebSocket-сессии. Completed — сессия завершилась после апгрейда; контроллер
/// отвечает 101 внутри lazy-callback. Остальные значения — отказ до апгрейда, HTTP 503.
/// </summary>
public enum WebSocketSessionOutcome
{
    Completed,
    DeliveryUnavailable,
    ServerStopping
}
