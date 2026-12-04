namespace Telemetry.Ingest;

public sealed class QueueMonitor(QueuePublisher publisher, ILogger<QueueMonitor> logger) : BackgroundService
{
    private long _live;
    private long _backfill;

    public long LiveDepth => Interlocked.Read(ref _live);
    public long BackfillDepth => Interlocked.Read(ref _backfill);

    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        using var timer = new PeriodicTimer(TimeSpan.FromMilliseconds(500));
        do
        {
            try
            {
                var (live, backfill) = await publisher.GetDepthAsync(ct);
                Interlocked.Exchange(ref _live, live);
                Interlocked.Exchange(ref _backfill, backfill);
            }
            catch (Exception e) when (e is not OperationCanceledException)
            {
                logger.LogWarning("queue depth check failed: {Message}", e.Message);
            }
        } while (await timer.WaitForNextTickAsync(ct));
    }
}
