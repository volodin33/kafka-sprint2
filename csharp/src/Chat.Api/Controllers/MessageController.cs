using Chat.Api.Application.Messages.Commands;
using Chat.Api.Auth;
using Chat.Api.Contracts;
using MediatR;
using Microsoft.AspNetCore.Mvc;

namespace Chat.Api.Controllers;

[ApiController]
[Route("messages")]
public sealed class MessageController(ISender sender) : ControllerBase
{
    [HttpPost]
    public async Task<ActionResult<MessageAcceptedResponse>> SendAsync(
        [FromBody] SendMessageRequest request, CancellationToken cancellationToken)
    {
        var command = new SendMessageCommand(User.GetRequiredUserId(), request.RecipientId, request.Message);
        var receipt = await sender.Send(command, cancellationToken);
        if (receipt is null)
        {
            return Problem(statusCode: StatusCodes.Status404NotFound,
                detail: $"получатель '{request.RecipientId}' не найден.");
        }

        return Accepted(new MessageAcceptedResponse(receipt.MessageId, receipt.Timestamp));
    }
}
