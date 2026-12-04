using System.Collections.Concurrent;

namespace Telemetry.Ingest;

public sealed class Deduplicator
{
    private readonly ConcurrentDictionary<string, TrainSlot> _trains = new();

    public async Task<TrainSlot> AcquireAsync(string trainId, CancellationToken ct)
    {
        var slot = _trains.GetOrAdd(trainId, _ => new TrainSlot());
        await slot.Gate.WaitAsync(ct);
        return slot;
    }

    public void Reset() => _trains.Clear();

    public int Trains => _trains.Count;

    public sealed class TrainSlot
    {
        public SemaphoreSlim Gate { get; } = new(1, 1);
        public long MaxSeq { get; set; }
        public void Release() => Gate.Release();
    }
}
