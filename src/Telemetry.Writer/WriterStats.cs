using System.Diagnostics;
using System.Text;

namespace Telemetry.Writer;

public sealed class WriterStats
{
    private long _writtenLive;
    private long _writtenBackfill;
    private long _batches;
    private long _failedBatches;
    private long _invalid;
    private long _redelivered;
    private long _stateUpdates;
    private long _pausedMs;
    private long _lastBatchMs;
    private long _liveReady;
    private long _backfillReady;

    public Stopwatch Clock { get; } = Stopwatch.StartNew();

    public long WrittenLive => Interlocked.Read(ref _writtenLive);
    public long WrittenBackfill => Interlocked.Read(ref _writtenBackfill);
    public long Batches => Interlocked.Read(ref _batches);
    public long FailedBatches => Interlocked.Read(ref _failedBatches);
    public long Invalid => Interlocked.Read(ref _invalid);
    public long Redelivered => Interlocked.Read(ref _redelivered);
    public long StateUpdates => Interlocked.Read(ref _stateUpdates);
    public long BackfillPausedMs => Interlocked.Read(ref _pausedMs);
    public long LastBatchMs => Interlocked.Read(ref _lastBatchMs);
    public long LiveReady => Interlocked.Read(ref _liveReady);
    public long BackfillReady => Interlocked.Read(ref _backfillReady);

    public void Written(int live, int backfill, int stateUpdates, int redelivered, TimeSpan elapsed)
    {
        Interlocked.Add(ref _writtenLive, live);
        Interlocked.Add(ref _writtenBackfill, backfill);
        Interlocked.Add(ref _stateUpdates, stateUpdates);
        Interlocked.Add(ref _redelivered, redelivered);
        Interlocked.Increment(ref _batches);
        Interlocked.Exchange(ref _lastBatchMs, (long)elapsed.TotalMilliseconds);
    }

    public void BatchFailed() => Interlocked.Increment(ref _failedBatches);
    public void InvalidMessage() => Interlocked.Increment(ref _invalid);
    public void Paused(TimeSpan time) => Interlocked.Add(ref _pausedMs, (long)time.TotalMilliseconds);

    public void QueueDepth(long live, long backfill)
    {
        Interlocked.Exchange(ref _liveReady, live);
        Interlocked.Exchange(ref _backfillReady, backfill);
    }

    public string ToPrometheus()
    {
        var sb = new StringBuilder();
        sb.AppendLine("# TYPE writer_rows_total counter");
        sb.AppendLine($"writer_rows_total{{queue=\"live\"}} {WrittenLive}");
        sb.AppendLine($"writer_rows_total{{queue=\"backfill\"}} {WrittenBackfill}");
        sb.AppendLine("# TYPE writer_batches_total counter");
        sb.AppendLine($"writer_batches_total{{result=\"ok\"}} {Batches}");
        sb.AppendLine($"writer_batches_total{{result=\"failed\"}} {FailedBatches}");
        sb.AppendLine("# TYPE writer_redelivered_total counter");
        sb.AppendLine($"writer_redelivered_total {Redelivered}");
        sb.AppendLine("# TYPE writer_invalid_total counter");
        sb.AppendLine($"writer_invalid_total {Invalid}");
        sb.AppendLine("# TYPE writer_state_updates_total counter");
        sb.AppendLine($"writer_state_updates_total {StateUpdates}");
        sb.AppendLine("# TYPE writer_backfill_paused_ms_total counter");
        sb.AppendLine($"writer_backfill_paused_ms_total {BackfillPausedMs}");
        sb.AppendLine("# TYPE writer_last_batch_ms gauge");
        sb.AppendLine($"writer_last_batch_ms {LastBatchMs}");
        return sb.ToString();
    }
}
