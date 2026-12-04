namespace Telemetry.Ingest;

public sealed class IngestOptions
{
    public string Rabbit { get; set; } = "localhost";
    public int PublishChannels { get; set; } = 8;
    public int MaxInFlight { get; set; } = 200;
    public long MaxLiveDepth { get; set; } = 50_000;
    public long MaxBackfillDepth { get; set; } = 200_000;
    public int BackfillThresholdSeconds { get; set; } = 30;
    public int MaxFutureSkewSeconds { get; set; } = 5;
    public int MaxAgeDays { get; set; } = 7;
    public int RetryAfterSeconds { get; set; } = 2;
    public string? StatsFile { get; set; }
}

public sealed class ClickHouseOptions
{
    public string Url { get; set; } = "http://localhost:8123";
    public string User { get; set; } = "telemetry";
    public string Password { get; set; } = "telemetry";
    public string Table { get; set; } = "telemetry.telemetry_raw";
}
