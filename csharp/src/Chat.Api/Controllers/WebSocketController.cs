using Chat.Api.Application.WebSockets;
using Chat.Api.Application.WebSockets.Commands;
using Chat.Api.Auth;
using MediatR;
using Microsoft.AspNetCore.Mvc;

namespace Chat.Api.Controllers;

[ApiController]
[Route("ws")]
public sealed class WebSocketController(ISender sender) : ControllerBase
{
    [HttpGet]
    public async Task<IActionResult> ConnectAsync(CancellationToken cancellationToken)
    {
        var webSockets = HttpContext.WebSockets;
        if (!webSockets.IsWebSocketRequest)
        {
            return Problem(statusCode: StatusCodes.Status400BadRequest,
                detail: "ожидается WebSocket-апгрейд GET /ws с заголовком X-User-Id: <user id>.");
        }

        var command = new StartWebSocketSessionCommand(User.GetRequiredUserId(), webSockets.AcceptWebSocketAsync);
        var outcome = await sender.Send(command, cancellationToken);

        return outcome switch
        {
            WebSocketSessionOutcome.Completed => new EmptyResult(),
            WebSocketSessionOutcome.DeliveryUnavailable => Problem(statusCode: StatusCodes.Status503ServiceUnavailable,
                detail: "доставка сообщений не готова; повторите подключение."),
            WebSocketSessionOutcome.ServerStopping => Problem(statusCode: StatusCodes.Status503ServiceUnavailable,
                detail: "сервер останавливается; повторите подключение."),
            _ => throw new InvalidOperationException("Неизвестный результат WebSocket-сессии.")
        };
    }
}
