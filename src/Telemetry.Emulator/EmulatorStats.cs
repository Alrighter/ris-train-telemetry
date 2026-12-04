namespace Telemetry.Emulator;

public sealed class EmulatorStats
{
    private long _sent;
    private long _requests;
    private long _rejected;
    private long _failed;
    private long _latencyTicks;
    private long _intervalRequests;
    private long _intervalLatencyTicks;

    public long Sent => Interlocked.Read(ref _sent);
    public long Requests => Interlocked.Read(ref _requests);
    public long Rejected => Interlocked.Read(ref _rejected);
    public long Failed => Interlocked.Read(ref _failed);

    public void Accepted(int count, TimeSpan latency)
    {
        Interlocked.Add(ref _sent, count);
        Request(latency);
    }

    public void TooManyRequests(TimeSpan latency)
    {
        Interlocked.Increment(ref _rejected);
        Request(latency);
    }

    public void Failure() => Interlocked.Increment(ref _failed);

    public double TakeAvgLatencyMs()
    {
        var requests = Interlocked.Exchange(ref _intervalRequests, 0);
        var ticks = Interlocked.Exchange(ref _intervalLatencyTicks, 0);
        return requests == 0 ? 0 : TimeSpan.FromTicks(ticks / requests).TotalMilliseconds;
    }

    private void Request(TimeSpan latency)
    {
        Interlocked.Increment(ref _requests);
        Interlocked.Add(ref _latencyTicks, latency.Ticks);
        Interlocked.Increment(ref _intervalRequests);
        Interlocked.Add(ref _intervalLatencyTicks, latency.Ticks);
    }
}
