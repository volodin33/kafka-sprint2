using Chat.Api.Application.Blocks.Commands;
using Chat.Api.Application.Blocks.Queries;
using Chat.Api.Auth;
using Chat.Api.Contracts;
using MediatR;
using Microsoft.AspNetCore.Mvc;

namespace Chat.Api.Controllers;

[ApiController]
[Route("me/blocks")]
public sealed class BlockController(ISender sender) : ControllerBase
{
    [HttpGet]
    public async Task<ActionResult<BlocksResponse>> GetAsync(CancellationToken cancellationToken)
    {
        var senderIds = await sender.Send(new GetOwnBlocksQuery(User.GetRequiredUserId()), cancellationToken);
        if (senderIds is null)
        {
            return Problem(statusCode: StatusCodes.Status503ServiceUnavailable,
                detail: "список блокировок временно недоступен, повторите запрос позже.");
        }

        return Ok(new BlocksResponse([.. senderIds]));
    }

    [HttpPut("{senderId}")]
    public async Task<IActionResult> BlockAsync([FromRoute] string? senderId, CancellationToken cancellationToken)
    {
        var published = senderId is not null && await sender.Send(
            new BlockSenderCommand(User.GetRequiredUserId(), senderId), cancellationToken);
        return BlockWriteResult(senderId, published);
    }

    [HttpDelete("{senderId}")]
    public async Task<IActionResult> UnblockAsync([FromRoute] string? senderId, CancellationToken cancellationToken)
    {
        var published = senderId is not null && await sender.Send(
            new UnblockSenderCommand(User.GetRequiredUserId(), senderId), cancellationToken);
        return BlockWriteResult(senderId, published);
    }

    private IActionResult BlockWriteResult(string? senderId, bool published)
    {
        // MVC привязывает состоящий из пробелов сегмент как null. Такого отправителя нет.
        if (!published)
        {
            return Problem(statusCode: StatusCodes.Status404NotFound,
                detail: senderId is null ? "отправитель не найден." : $"отправитель '{senderId}' не найден.");
        }

        return Accepted();
    }
}
