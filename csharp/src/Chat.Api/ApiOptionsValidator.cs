using Microsoft.Extensions.Options;

namespace Chat.Api;

/// <summary>
/// Проверяет связанные и диапазонные значения до открытия порта и подключения к Kafka.
/// Сообщения сохраняют имена ключей конфигурации, чтобы ошибка указывала на место исправления.
/// </summary>
internal sealed class ApiOptionsValidator : IValidateOptions<ApiOptions>
{
    public ValidateOptionsResult Validate(string? name, ApiOptions options)
    {
        var errors = new List<string>();

        Required(options.Kafka.BootstrapServers, "Kafka:BootstrapServers", errors);
        var messagesTopic = Required(options.Kafka.MessagesTopic, "Kafka:MessagesTopic", errors);
        var blockedUsersTopic = Required(options.Kafka.BlockedUsersTopic, "Kafka:BlockedUsersTopic", errors);
        var censorshipRulesTopic = Required(options.Kafka.CensorshipRulesTopic, "Kafka:CensorshipRulesTopic", errors);
        var filteredMessagesTopic = Required(options.Kafka.FilteredMessagesTopic, "Kafka:FilteredMessagesTopic", errors);
        Required(options.Kafka.DeliveryGroupId, "Kafka:DeliveryGroupId", errors);

        if (options.Kafka.ProduceTimeoutSeconds <= 0)
            errors.Add("Kafka:ProduceTimeoutSeconds (должен быть > 0)");

        if (string.Equals(messagesTopic, blockedUsersTopic, StringComparison.Ordinal) && messagesTopic.Length > 0)
            errors.Add("Kafka:MessagesTopic и Kafka:BlockedUsersTopic совпадают");
        if (string.Equals(messagesTopic, censorshipRulesTopic, StringComparison.Ordinal) && messagesTopic.Length > 0)
            errors.Add("Kafka:MessagesTopic и Kafka:CensorshipRulesTopic совпадают");
        if (string.Equals(blockedUsersTopic, censorshipRulesTopic, StringComparison.Ordinal) && blockedUsersTopic.Length > 0)
            errors.Add("Kafka:BlockedUsersTopic и Kafka:CensorshipRulesTopic совпадают");
        if (string.Equals(messagesTopic, filteredMessagesTopic, StringComparison.Ordinal) && messagesTopic.Length > 0)
            errors.Add("Kafka:MessagesTopic и Kafka:FilteredMessagesTopic совпадают");
        if (string.Equals(blockedUsersTopic, filteredMessagesTopic, StringComparison.Ordinal) && blockedUsersTopic.Length > 0)
            errors.Add("Kafka:BlockedUsersTopic и Kafka:FilteredMessagesTopic совпадают");
        if (string.Equals(censorshipRulesTopic, filteredMessagesTopic, StringComparison.Ordinal) && censorshipRulesTopic.Length > 0)
            errors.Add("Kafka:CensorshipRulesTopic и Kafka:FilteredMessagesTopic совпадают");

        if (!Uri.TryCreate(options.InternalWorker.BaseUrl, UriKind.Absolute, out var baseUri)
            || (baseUri.Scheme != Uri.UriSchemeHttp && baseUri.Scheme != Uri.UriSchemeHttps))
        {
            errors.Add("InternalWorker:BaseUrl (нужен абсолютный http:// или https:// адрес Worker)");
        }

        if (options.InternalWorker.TimeoutSeconds <= 0)
            errors.Add("InternalWorker:TimeoutSeconds (должен быть > 0)");

        if (options.Profiles.Count < 2)
        {
            errors.Add("Profiles (нужно не менее двух заранее созданных профилей)");
        }
        else
        {
            var userIds = new HashSet<string>(StringComparer.Ordinal);
            var logins = new HashSet<string>(StringComparer.OrdinalIgnoreCase);

            for (var i = 0; i < options.Profiles.Count; i++)
            {
                var profile = options.Profiles[i];
                var prefix = $"Profiles[{i}]";

                var userId = Required(profile.UserId, $"{prefix}:UserId", errors);
                var login = Required(profile.Login, $"{prefix}:Login", errors);
                Required(profile.DisplayName, $"{prefix}:DisplayName", errors);

                if (userId.Length > 0 && !userIds.Add(userId))
                    errors.Add($"{prefix}:UserId ({userId}) повторяется");
                if (login.Length > 0 && !logins.Add(login))
                    errors.Add($"{prefix}:Login ({login}) повторяется");
            }
        }

        return errors.Count > 0
            ? ValidateOptionsResult.Fail($"appsettings.json содержит неверные значения: {string.Join(", ", errors)}. Запуск отклонён до подключения к Kafka.")
            : ValidateOptionsResult.Success;
    }

    private static string Required(string? value, string name, List<string> errors)
    {
        if (string.IsNullOrWhiteSpace(value))
        {
            errors.Add(name);
            return string.Empty;
        }

        return value.Trim();
    }
}
