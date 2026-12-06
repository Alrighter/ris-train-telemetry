using System.Diagnostics;
using System.Threading.Channels;
using RabbitMQ.Client;
using Telemetry.Contracts;

namespace Telemetry.Writer;

public readonly record struct Delivery(ulong Tag, TelemetryMessage? Message, bool Backfill, bool Redelivered);

// Конвеєр одного RabbitMQ-каналу: накопичує доставки до BatchSize або FlushInterval (що настане раніше),
// пише пачку в ClickHouse і PostgreSQL паралельно і тільки після успіху обох робить
// BasicAck(multiple: true) на останній delivery tag пачки. Якщо запис упав, пачка повертається
// в чергу (BasicNack requeue) і буде доставлена повторно; повтор у сховищі прибирає ReplacingMergeTree.
public sealed class BatchPipeline(
    string name,
    IChannel rabbit,
    int batchSize,
    TimeSpan flushInterval,
    TimeSpan retryDelay,
    ClickHouseSink clickHouse,
    StateSink state,
    WriterStats stats,
    ILogger logger)
{
    private readonly Channel<Delivery> _input = Channel.CreateUnbounded<Delivery>(
        new UnboundedChannelOptions { SingleReader = true, SingleWriter = false });

    public string Name { get; } = name;

    private int _pending;

    // доставлено з RabbitMQ, але ще не взято в пачку
    public int Pending => Volatile.Read(ref _pending);

    public async ValueTask EnqueueAsync(Delivery delivery, CancellationToken ct)
    {
        Interlocked.Increment(ref _pending);
        await _input.Writer.WriteAsync(delivery, ct);
    }

    public async Task RunAsync(Func<CancellationToken, Task>? beforeWrite, CancellationToken ct)
    {
        var reader = _input.Reader;
        var batch = new List<Delivery>(batchSize);
        while (await reader.WaitToReadAsync(ct))
        {
            var started = Stopwatch.GetTimestamp();
            while (true)
            {
                while (batch.Count < batchSize && reader.TryRead(out var delivery))
                {
                    batch.Add(delivery);
                    Interlocked.Decrement(ref _pending);
                }
                if (batch.Count >= batchSize) break;

                var remaining = flushInterval - Stopwatch.GetElapsedTime(started);
                if (remaining <= TimeSpan.Zero || !await WaitAsync(reader, remaining, ct)) break;
            }

            if (beforeWrite is not null) await beforeWrite(ct);
            await WriteAsync(batch, ct);
            batch.Clear();
        }
    }

    private async Task WriteAsync(List<Delivery> batch, CancellationToken ct)
    {
        var lastTag = batch[^1].Tag;
        var rows = new List<TelemetryMessage>(batch.Count);
        int live = 0, backfill = 0, redelivered = 0;
        foreach (var d in batch)
        {
            if (d.Redelivered) redelivered++;
            if (d.Message is null)
            {
                stats.InvalidMessage();
                continue;
            }

            rows.Add(d.Message);
            if (d.Backfill) backfill++;
            else live++;
        }

        var sw = Stopwatch.StartNew();
        try
        {
            var stateTask = rows.Count > 0 ? state.UpsertAsync(rows, ct) : Task.FromResult(0);
            var insertTask = rows.Count > 0 ? clickHouse.InsertAsync(rows, ct) : Task.CompletedTask;
            await Task.WhenAll(insertTask, stateTask);
            await rabbit.BasicAckAsync(lastTag, multiple: true, ct);
            stats.Written(live, backfill, stateTask.Result, redelivered, sw.Elapsed);
        }
        catch (Exception e) when (!ct.IsCancellationRequested && rabbit.IsOpen)
        {
            stats.BatchFailed();
            logger.LogWarning("{Pipeline}: batch of {Count} rows failed after {Elapsed} ms, requeue: {Error}",
                Name, batch.Count, (long)sw.Elapsed.TotalMilliseconds, e.Message);
            await Task.Delay(retryDelay, ct);
            await rabbit.BasicNackAsync(lastTag, multiple: true, requeue: true, ct);
        }
    }

    private static async Task<bool> WaitAsync(ChannelReader<Delivery> reader, TimeSpan timeout, CancellationToken ct)
    {
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        cts.CancelAfter(timeout);
        try
        {
            return await reader.WaitToReadAsync(cts.Token);
        }
        catch (OperationCanceledException) when (!ct.IsCancellationRequested)
        {
            return false;
        }
    }
}
