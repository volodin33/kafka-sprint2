using Newtonsoft.Json;

namespace Chat.StreamWorker;

internal sealed record BlockState(
    [property: JsonProperty("is_blocked", Required = Required.Always)] bool IsBlocked);
