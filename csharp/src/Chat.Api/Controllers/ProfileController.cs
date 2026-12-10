using Chat.Api.Application.Profiles;
using Chat.Api.Application.Profiles.Commands;
using Chat.Api.Application.Profiles.Queries;
using Chat.Api.Auth;
using Chat.Api.Contracts;
using MediatR;
using Microsoft.AspNetCore.Mvc;

namespace Chat.Api.Controllers;

[ApiController]
public sealed class ProfileController(ISender sender) : ControllerBase
{
    [HttpGet("/me")]
    public async Task<ActionResult<ProfileResponse>> GetMeAsync(CancellationToken cancellationToken)
    {
        var profile = await sender.Send(new GetOwnProfileQuery(User.GetRequiredUserId()), cancellationToken);
        return Ok(ToResponse(profile));
    }

    [HttpPatch("/me")]
    public async Task<ActionResult<ProfileResponse>> PatchMeAsync(
        [FromBody] ProfilePatchRequest request,
        CancellationToken cancellationToken)
    {
        var command = new UpdateOwnProfileCommand(User.GetRequiredUserId(), request.Login, request.DisplayName);
        var profile = await sender.Send(command, cancellationToken);
        if (profile is null)
        {
            return Problem(
                statusCode: StatusCodes.Status409Conflict,
                detail: $"логин '{request.Login}' уже занят.");
        }

        return Ok(ToResponse(profile));
    }

    [HttpGet("/users/{id}")]
    public async Task<ActionResult<ProfileResponse>> GetUserAsync([FromRoute] string? id, CancellationToken cancellationToken)
    {
        var profile = id is null ? null : await sender.Send(new GetUserProfileQuery(id), cancellationToken);
        if (profile is null)
        {
            return Problem(
                statusCode: StatusCodes.Status404NotFound,
                detail: id is null ? "пользователь не найден." : $"пользователь '{id}' не найден.");
        }

        return Ok(ToResponse(profile));
    }

    private static ProfileResponse ToResponse(ProfileDetails profile)
        => new(profile.UserId, profile.Login, profile.DisplayName);
}
