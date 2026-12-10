using System.Net.WebSockets;
using MediatR;

namespace Chat.Api.Application.WebSockets.Commands;

internal sealed record StartWebSocketSessionCommand(string UserId, Func<Task<WebSocket>> AcceptWebSocketAsync)
    : IRequest<WebSocketSessionOutcome>;
