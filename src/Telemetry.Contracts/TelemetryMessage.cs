namespace Telemetry.Contracts;

public sealed record TelemetryMessage
{
    public required string TrainId { get; init; }
    public required long Seq { get; init; }
    public required DateTimeOffset Ts { get; init; }
    public double Lat { get; init; }
    public double Lon { get; init; }
    public double SpeedKmh { get; init; }
    public double MotorTempC { get; init; }
    public double BrakePressureBar { get; init; }
    public double LineVoltageV { get; init; }

    public DateTimeOffset? ReceivedAt { get; init; }
}

public sealed record TelemetryBatch(IReadOnlyList<TelemetryMessage> Messages);
