using System.Text.RegularExpressions;
using Telemetry.Contracts;

namespace Telemetry.Ingest;

public static partial class Validator
{
    [GeneratedRegex(@"^T-\d{4}$")]
    private static partial Regex TrainIdPattern();

    public static bool IsValid(TelemetryMessage m, DateTimeOffset now, IngestOptions o) =>
        m.TrainId is not null && TrainIdPattern().IsMatch(m.TrainId)
        && m.Seq > 0
        && m.Ts <= now.AddSeconds(o.MaxFutureSkewSeconds)
        && m.Ts >= now.AddDays(-o.MaxAgeDays)
        && double.IsFinite(m.Lat) && m.Lat is >= -90 and <= 90
        && double.IsFinite(m.Lon) && m.Lon is >= -180 and <= 180
        && double.IsFinite(m.SpeedKmh) && m.SpeedKmh >= 0
        && double.IsFinite(m.MotorTempC)
        && double.IsFinite(m.BrakePressureBar)
        && double.IsFinite(m.LineVoltageV);

    public static bool IsBackfill(TelemetryMessage m, DateTimeOffset now, IngestOptions o) =>
        now - m.Ts > TimeSpan.FromSeconds(o.BackfillThresholdSeconds);
}
