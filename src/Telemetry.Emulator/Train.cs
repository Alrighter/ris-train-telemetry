using System.Collections.Concurrent;
using Telemetry.Contracts;

namespace Telemetry.Emulator;

public sealed class Train(string id, Random rnd)
{
    private long _seq;
    private long _acked;
    private double _lat = 50.45 + rnd.NextDouble() * 0.5;
    private double _lon = 30.52 + rnd.NextDouble() * 0.5;
    private double _speed = 60 + rnd.NextDouble() * 40;
    private double _motorTemp = 55 + rnd.NextDouble() * 10;

    public string Id { get; } = id;
    public volatile bool Online = true;
    public ConcurrentQueue<TelemetryMessage> Buffer { get; } = new();
    public long LastSeq => Interlocked.Read(ref _seq);
    public long AckedSeq => Interlocked.Read(ref _acked);

    public void Preload(int seconds, DateTimeOffset now)
    {
        for (var s = seconds; s >= 1; s--)
            Read(now.AddSeconds(-s));
    }

    public TelemetryMessage Read(DateTimeOffset ts)
    {
        _speed = Math.Clamp(_speed + (rnd.NextDouble() - 0.5) * 4, 0, 160);
        _motorTemp = Math.Clamp(_motorTemp + (rnd.NextDouble() - 0.48) * 0.5, 30, 110);
        _lat += _speed / 3600 / 111 * 0.7;
        _lon += _speed / 3600 / 71 * 0.7;

        var msg = new TelemetryMessage
        {
            TrainId = Id,
            Seq = Interlocked.Increment(ref _seq),
            Ts = ts,
            Lat = Math.Round(_lat, 6),
            Lon = Math.Round(_lon, 6),
            SpeedKmh = Math.Round(_speed, 1),
            MotorTempC = Math.Round(_motorTemp, 1),
            BrakePressureBar = Math.Round(4.8 + rnd.NextDouble() * 0.4, 2),
            LineVoltageV = Math.Round(2900 + rnd.NextDouble() * 200, 1),
        };
        Buffer.Enqueue(msg);
        return msg;
    }

    public void Ack(IReadOnlyList<TelemetryMessage> batch)
    {
        for (var i = 0; i < batch.Count; i++)
            Buffer.TryDequeue(out _);
        Interlocked.Exchange(ref _acked, batch[^1].Seq);
    }
}
