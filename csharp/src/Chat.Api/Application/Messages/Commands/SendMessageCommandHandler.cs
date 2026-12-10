using System.Globalization;
using System.Text.Json;
using Chat.Api.Data;
using Chat.Api.Messaging;
using MediatR;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Options;

namespace Chat.Api.Application.Messages.Commands;

internal sealed class SendMessageCommandHandler(
    AppDbContext db, ChatKafkaProducer producer, IOptions<ApiOptions> options, ProfileIdAliases profileIds)
    : IRequestHandler<SendMessageCommand, MessageReceipt?>
{
    public async Task<MessageReceipt?> Handle(SendMessageCommand request, CancellationToken cancellationToken)
    {
        var recipientId = profileIds.ToStoredId(request.RecipientId);
        var recipientExists = await db.Profiles.AnyAsync(profile => profile.UserId == recipientId, cancellationToken);
        if (!recipientExists)
        {
            return null;
        }

        var messageId = Guid.NewGuid().ToString();
        var timestamp = DateTime.UtcNow.ToString("O", CultureInfo.InvariantCulture);
        var payload = JsonSerializer.Serialize(new
        {
            user_id = request.SenderId,
            recipient_id = recipientId,
            message = request.Message,
            message_id = messageId,
            timestamp
        });

        await producer.ProduceAsync(options.Value.Kafka.MessagesTopic!,
            KafkaContracts.PairKey(recipientId, request.SenderId), payload, cancellationToken);

        return new MessageReceipt(messageId, timestamp);
    }
}
