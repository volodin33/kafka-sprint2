using MediatR;

namespace Chat.Api.Application.Blocks.Commands;

internal sealed class UnblockSenderCommandHandler(BlockWriter writer) : IRequestHandler<UnblockSenderCommand, bool>
{
    public Task<bool> Handle(UnblockSenderCommand request, CancellationToken cancellationToken)
        => writer.SetBlockAsync(request.OwnerId, request.SenderId, isBlocked: false, cancellationToken);
}
