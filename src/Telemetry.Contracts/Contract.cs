using System.Text.Json;

namespace Telemetry.Contracts;

public static class Contract
{
    public const string LiveQueue = "telemetry.live";
    public const string BackfillQueue = "telemetry.backfill";

    public static readonly JsonSerializerOptions Json = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.SnakeCaseLower,
        PropertyNameCaseInsensitive = true,
    };
}
