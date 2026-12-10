using MediatR;

namespace Chat.Api.Application.Blocks.Commands;

internal sealed record UnblockSenderCommand(string OwnerId, string SenderId) : IRequest<bool>;
