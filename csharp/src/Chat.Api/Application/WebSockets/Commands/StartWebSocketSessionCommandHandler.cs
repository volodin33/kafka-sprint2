using Chat.Api.Realtime;
using MediatR;

namespace Chat.Api.Application.WebSockets.Commands;

internal sealed class StartWebSocketSessionCommandHandler(
    ConnectionRegistry connections,
    FilteredMessagesDeliveryService delivery,
    ILogger<StartWebSocketSessionCommandHandler> logger)
    : IRequestHandler<StartWebSocketSessionCommand, WebSocketSessionOutcome>
{
    public async Task<WebSocketSessionOutcome> Handle(StartWebSocketSessionCommand request,
        CancellationToken cancellationToken)
    {
        // До установки стартовых позиций доставка может пропустить первую запись при старте с конца топика.
        if (!delivery.IsReady)
            return WebSocketSessionOutcome.DeliveryUnavailable;

        if (!connections.IsAccepting)
            return WebSocketSessionOutcome.ServerStopping;

        // Регистрируем подключение до отправки 101, чтобы доставка могла дождаться привязки сокета.
        var connection = new WebSocketConnection(request.UserId);
        connections.Add(connection);
        try
        {
            // AbortAll мог снять снимок реестра между первой проверкой и регистрацией.
            if (!connections.IsAccepting)
            {
                connection.Abort();
                return WebSocketSessionOutcome.ServerStopping;
            }

            var socket = await request.AcceptWebSocketAsync();
            connection.AttachSocket(socket);
            logger.LogInformation("WebSocket подключён: пользователь {UserId}.", request.UserId);
            await connection.WaitUntilClosedAsync(cancellationToken);
            return WebSocketSessionOutcome.Completed;
        }
        finally
        {
            connections.Remove(connection);
            connection.Dispose();
            logger.LogInformation("WebSocket отключён: пользователь {UserId}.", request.UserId);
        }
    }
}
