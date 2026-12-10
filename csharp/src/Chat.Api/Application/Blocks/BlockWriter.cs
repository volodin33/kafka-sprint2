using System.Text.Json;
using Chat.Api.Data;
using Chat.Api.Messaging;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Options;

namespace Chat.Api.Application.Blocks;

internal sealed class BlockWriter(
    AppDbContext db, ChatKafkaProducer producer, IOptions<ApiOptions> options, ProfileIdAliases profileIds)
{
    public async Task<bool> SetBlockAsync(
        string ownerId, string senderId, bool isBlocked, CancellationToken cancellationToken)
    {
        var storedSenderId = profileIds.ToStoredId(senderId);
        var senderExists = await db.Profiles.AnyAsync(profile => profile.UserId == storedSenderId, cancellationToken);
        if (!senderExists)
        {
            return false;
        }

        var payload = JsonSerializer.Serialize(new { is_blocked = isBlocked });
        await producer.ProduceAsync(options.Value.Kafka.BlockedUsersTopic!,
            KafkaContracts.PairKey(ownerId, storedSenderId), payload, cancellationToken);

        return true;
    }
}
