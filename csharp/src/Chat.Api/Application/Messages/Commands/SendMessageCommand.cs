using MediatR;

namespace Chat.Api.Application.Messages.Commands;

internal sealed record SendMessageCommand(string SenderId, string RecipientId, string Message)
    : IRequest<MessageReceipt?>;

internal sealed record MessageReceipt(string MessageId, string Timestamp);
