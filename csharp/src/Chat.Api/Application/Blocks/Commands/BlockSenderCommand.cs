using MediatR;

namespace Chat.Api.Application.Blocks.Commands;

internal sealed record BlockSenderCommand(string OwnerId, string SenderId) : IRequest<bool>;
