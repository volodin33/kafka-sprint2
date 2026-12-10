using MediatR;

namespace Chat.Api.Application.Blocks.Commands;

internal sealed class BlockSenderCommandHandler(BlockWriter writer) : IRequestHandler<BlockSenderCommand, bool>
{
    public Task<bool> Handle(BlockSenderCommand request, CancellationToken cancellationToken)
        => writer.SetBlockAsync(request.OwnerId, request.SenderId, isBlocked: true, cancellationToken);
}
