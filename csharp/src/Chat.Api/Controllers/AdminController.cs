using Chat.Api.Application.Censorship.Commands;
using Chat.Api.Application.Censorship.Queries;
using Chat.Api.Contracts;
using MediatR;
using Microsoft.AspNetCore.Mvc;

namespace Chat.Api.Controllers;

[ApiController]
[Route("admin/censorship-rules")]
public sealed class AdminController(ISender sender) : ControllerBase
{
    [HttpGet]
    [ProducesResponseType(typeof(CensorshipRulesSnapshot), StatusCodes.Status200OK)]
    [ProducesResponseType(StatusCodes.Status404NotFound)]
    public async Task<IActionResult> GetCensorshipRulesAsync(CancellationToken cancellationToken)
    {
        var snapshot = await sender.Send(new GetCensorshipRulesQuery(), cancellationToken);
        return snapshot is null
            ? Problem(statusCode: StatusCodes.Status404NotFound,
                detail: "снимок словаря цензуры ещё не публиковался.")
            : Ok(snapshot);
    }

    [HttpPut]
    [ProducesResponseType(StatusCodes.Status202Accepted)]
    public async Task<IActionResult> ReplaceCensorshipRulesAsync(
        [FromBody] CensorshipRulesRequest request, CancellationToken cancellationToken)
    {
        var command = new ReplaceCensorshipRulesCommand(request.Version, [.. request.Words]);
        await sender.Send(command, cancellationToken);
        return Accepted();
    }
}
