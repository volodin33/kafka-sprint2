using System.Collections.Immutable;
using MediatR;

namespace Chat.Api.Application.Censorship.Commands;

internal sealed record ReplaceCensorshipRulesCommand(int Version, ImmutableArray<string> Words) : IRequest;
