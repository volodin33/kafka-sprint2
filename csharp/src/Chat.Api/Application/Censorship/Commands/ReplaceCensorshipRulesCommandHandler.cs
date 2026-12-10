using System.Text.Json;
using Chat.Api.Messaging;
using MediatR;
using Microsoft.Extensions.Options;

namespace Chat.Api.Application.Censorship.Commands;

internal sealed class ReplaceCensorshipRulesCommandHandler(ChatKafkaProducer producer, IOptions<ApiOptions> options)
    : IRequestHandler<ReplaceCensorshipRulesCommand>
{
    public Task Handle(ReplaceCensorshipRulesCommand request, CancellationToken cancellationToken)
    {
        var payload = JsonSerializer.Serialize(new
        {
            version = request.Version,
            words = request.Words.Select(word => word.Trim())
        });
        return producer.ProduceAsync(options.Value.Kafka.CensorshipRulesTopic!,
            KafkaContracts.DictionaryKey, payload, cancellationToken);
    }
}
