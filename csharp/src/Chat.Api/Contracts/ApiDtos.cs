namespace Chat.Api.Contracts;

public sealed record MessageAcceptedResponse(string MessageId, string Timestamp);

public sealed record BlocksResponse(string[] BlockedSenderIds);
