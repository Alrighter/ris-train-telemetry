using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text;

namespace Telemetry.Ingest;

public sealed class IngestStats
{
    private long _acceptedLive;
    private long _acceptedBackfill;
    private long _duplicates;
    private long _invalid;
    private long _batches;
    private long _naiveInserted;
    private long _naiveFailed;
    private long _publishErrors;
    private long _inFlight;
    private readonly ConcurrentDictionary<string, long> _rejected = new();

    public Stopwatch Clock { get; } = Stopwatch.StartNew();

    public long AcceptedLive => Interlocked.Read(ref _acceptedLive);
    public long AcceptedBackfill => Interlocked.Read(ref _acceptedBackfill);
    public long Duplicates => Interlocked.Read(ref _duplicates);
    public long Invalid => Interlocked.Read(ref _invalid);
    public long Batches => Interlocked.Read(ref _batches);
    public long NaiveInserted => Interlocked.Read(ref _naiveInserted);
    public long NaiveFailed => Interlocked.Read(ref _naiveFailed);
    public long PublishErrors => Interlocked.Read(ref _publishErrors);
    public long InFlight => Interlocked.Read(ref _inFlight);
    public long Rejected => _rejected.Values.Sum();

    public void Accepted(bool backfill) =>
        Interlocked.Increment(ref backfill ? ref _acceptedBackfill : ref _acceptedLive);

    public void Duplicate(int count) => Interlocked.Add(ref _duplicates, count);
    public void InvalidMessages(int count) => Interlocked.Add(ref _invalid, count);
    public void Batch() => Interlocked.Increment(ref _batches);
    public void Reject(string reason) => _rejected.AddOrUpdate(reason, 1, (_, v) => v + 1);
    public void NaiveInsert() => Interlocked.Increment(ref _naiveInserted);
    public void NaiveFailure() => Interlocked.Increment(ref _naiveFailed);
    public void PublishError() => Interlocked.Increment(ref _publishErrors);
    public void Enter() => Interlocked.Increment(ref _inFlight);
    public void Leave() => Interlocked.Decrement(ref _inFlight);

    public void Reset()
    {
        Interlocked.Exchange(ref _acceptedLive, 0);
        Interlocked.Exchange(ref _acceptedBackfill, 0);
        Interlocked.Exchange(ref _duplicates, 0);
        Interlocked.Exchange(ref _invalid, 0);
        Interlocked.Exchange(ref _batches, 0);
        Interlocked.Exchange(ref _naiveInserted, 0);
        Interlocked.Exchange(ref _naiveFailed, 0);
        Interlocked.Exchange(ref _publishErrors, 0);
        _rejected.Clear();
        Clock.Restart();
    }

    public string ToPrometheus(QueueMonitor monitor)
    {
        var sb = new StringBuilder();
        sb.AppendLine("# TYPE ingest_messages_total counter");
        sb.AppendLine($"ingest_messages_total{{queue=\"live\"}} {AcceptedLive}");
        sb.AppendLine($"ingest_messages_total{{queue=\"backfill\"}} {AcceptedBackfill}");
        sb.AppendLine("# TYPE ingest_duplicates_total counter");
        sb.AppendLine($"ingest_duplicates_total {Duplicates}");
        sb.AppendLine("# TYPE ingest_invalid_total counter");
        sb.AppendLine($"ingest_invalid_total {Invalid}");
        sb.AppendLine("# TYPE ingest_batches_total counter");
        sb.AppendLine($"ingest_batches_total {Batches}");
        sb.AppendLine("# TYPE ingest_rejected_total counter");
        foreach (var (reason, count) in _rejected)
            sb.AppendLine($"ingest_rejected_total{{reason=\"{reason}\"}} {count}");
        sb.AppendLine("# TYPE ingest_publish_errors_total counter");
        sb.AppendLine($"ingest_publish_errors_total {PublishErrors}");
        sb.AppendLine("# TYPE ingest_naive_inserts_total counter");
        sb.AppendLine($"ingest_naive_inserts_total{{result=\"ok\"}} {NaiveInserted}");
        sb.AppendLine($"ingest_naive_inserts_total{{result=\"failed\"}} {NaiveFailed}");
        sb.AppendLine("# TYPE ingest_in_flight gauge");
        sb.AppendLine($"ingest_in_flight {InFlight}");
        sb.AppendLine("# TYPE ingest_queue_depth gauge");
        sb.AppendLine($"ingest_queue_depth{{queue=\"live\"}} {monitor.LiveDepth}");
        sb.AppendLine($"ingest_queue_depth{{queue=\"backfill\"}} {monitor.BackfillDepth}");
        return sb.ToString();
    }
}
