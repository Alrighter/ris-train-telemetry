namespace Telemetry.Writer;

public sealed class WriterOptions
{
    public string Rabbit { get; set; } = "localhost";

    // true: окремі конвеєри для live і backfill, backfill чекає, поки live не розібраний.
    // false: один конвеєр, обидві черги рівноправно (для порівняння в E3).
    public bool LivePriority { get; set; } = true;

    public int BatchSize { get; set; } = 5000;
    public int FlushIntervalMs { get; set; } = 500;
    public ushort Prefetch { get; set; } = 10000;

    // backfill пише, лише коли в live-черзі не більше стількох повідомлень у стані ready
    public int LivePauseDepth { get; set; } = 0;
    public int QueuePollMs { get; set; } = 200;

    public int RetryDelayMs { get; set; } = 1000;
    public string? StatsFile { get; set; }
}

public sealed class ClickHouseOptions
{
    public string Url { get; set; } = "http://localhost:8123";
    public string User { get; set; } = "telemetry";
    public string Password { get; set; } = "telemetry";
    public string Table { get; set; } = "telemetry.telemetry_raw";
}

public sealed class PostgresOptions
{
    public string ConnectionString { get; set; } =
        "Host=localhost;Port=5432;Username=telemetry;Password=telemetry;Database=telemetry";
}
