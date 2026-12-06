using System.Diagnostics;
using System.Text.Json;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using Telemetry.Contracts;

namespace Telemetry.Writer;

// Підписується на telemetry.live і telemetry.backfill і роздає доставки конвеєрам.
//
// LivePriority = true: у кожної черги свій канал, свій споживач і свій конвеєр. Live пишеться без
// очікування, а backfill перед кожною пачкою чекає, поки live не має черги (ready у RabbitMQ або
// повна пачка в конвеєрі). Свіжі показання не стоять за backlog-ом ні в RabbitMQ, ні у writer-і.
//
// LivePriority = false: один канал і один конвеєр на обидві черги, доставки йдуть у пачки в порядку
// надходження. Так writer поводився б без пріоритету (порівняння в E3).
//
// Автоматичне відновлення з'єднання вимкнене: після розриву старі delivery tag недійсні, тому writer
// завершується, а непідтверджені повідомлення RabbitMQ поверне в чергу для наступного запуску.
public sealed class QueueConsumer(
    IOptions<WriterOptions> options,
    ClickHouseSink clickHouse,
    StateSink state,
    WriterStats stats,
    IHostApplicationLifetime lifetime,
    ILogger<QueueConsumer> logger) : BackgroundService
{
    private readonly WriterOptions _o = options.Value;
    private BatchPipeline? _live;

    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        var factory = new ConnectionFactory { HostName = _o.Rabbit, AutomaticRecoveryEnabled = false };
        await using var connection = await factory.CreateConnectionAsync("telemetry-writer", ct);
        connection.ConnectionShutdownAsync += (_, e) =>
        {
            if (!ct.IsCancellationRequested) Fail($"RabbitMQ connection closed: {e.ReplyText}");
            return Task.CompletedTask;
        };

        await using var admin = await connection.CreateChannelAsync(cancellationToken: ct);
        await admin.QueueDeclareAsync(Contract.LiveQueue, true, false, false, cancellationToken: ct);
        await admin.QueueDeclareAsync(Contract.BackfillQueue, true, false, false, cancellationToken: ct);

        var tasks = new List<Task> { PollDepthAsync(admin, ct) };
        if (_o.LivePriority)
        {
            var liveChannel = await connection.CreateChannelAsync(cancellationToken: ct);
            var backfillChannel = await connection.CreateChannelAsync(cancellationToken: ct);
            _live = Pipeline("live", liveChannel);
            var backfill = Pipeline("backfill", backfillChannel);
            await SubscribeAsync(liveChannel, Contract.LiveQueue, false, _live, ct);
            await SubscribeAsync(backfillChannel, Contract.BackfillQueue, true, backfill, ct);
            tasks.Add(Run(_live, null, ct));
            tasks.Add(Run(backfill, WaitForLiveAsync, ct));
        }
        else
        {
            var channel = await connection.CreateChannelAsync(cancellationToken: ct);
            var shared = Pipeline("shared", channel);
            await SubscribeAsync(channel, Contract.LiveQueue, false, shared, ct);
            await SubscribeAsync(channel, Contract.BackfillQueue, true, shared, ct);
            tasks.Add(Run(shared, null, ct));
        }

        logger.LogInformation(
            "Writer started: rabbit={Rabbit} live_priority={Priority} batch={Batch} flush={Flush}ms prefetch={Prefetch}",
            _o.Rabbit, _o.LivePriority, _o.BatchSize, _o.FlushIntervalMs, _o.Prefetch);

        try
        {
            await Task.WhenAll(tasks);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested) { }
    }

    private BatchPipeline Pipeline(string name, IChannel channel) =>
        new(name, channel, _o.BatchSize, TimeSpan.FromMilliseconds(_o.FlushIntervalMs),
            TimeSpan.FromMilliseconds(_o.RetryDelayMs), clickHouse, state, stats, logger);

    private async Task SubscribeAsync(IChannel channel, string queue, bool backfill, BatchPipeline pipeline,
        CancellationToken ct)
    {
        // prefetch не менший за пачку, інакше пачка ніколи не набереться
        await channel.BasicQosAsync(0, Math.Max(_o.Prefetch, (ushort)Math.Min(_o.BatchSize, ushort.MaxValue)), false, ct);
        var consumer = new AsyncEventingBasicConsumer(channel);
        consumer.ReceivedAsync += async (_, ea) =>
        {
            TelemetryMessage? message = null;
            try
            {
                message = JsonSerializer.Deserialize<TelemetryMessage>(ea.Body.Span, Contract.Json);
            }
            catch (JsonException) { }

            await pipeline.EnqueueAsync(new Delivery(ea.DeliveryTag, message, backfill, ea.Redelivered), ct);
        };
        await channel.BasicConsumeAsync(queue, false, consumer, ct);
    }

    private async Task Run(BatchPipeline pipeline, Func<CancellationToken, Task>? beforeWrite, CancellationToken ct)
    {
        try
        {
            await pipeline.RunAsync(beforeWrite, ct);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested) { }
        catch (Exception e)
        {
            Fail($"{pipeline.Name} pipeline stopped: {e.Message}");
        }
    }

    private bool LiveBusy() =>
        stats.LiveReady > _o.LivePauseDepth || (_live is not null && _live.Pending >= _o.BatchSize);

    private async Task WaitForLiveAsync(CancellationToken ct)
    {
        if (!LiveBusy()) return;
        var sw = Stopwatch.StartNew();
        while (LiveBusy()) await Task.Delay(20, ct);
        stats.Paused(sw.Elapsed);
    }

    private async Task PollDepthAsync(IChannel admin, CancellationToken ct)
    {
        using var timer = new PeriodicTimer(TimeSpan.FromMilliseconds(_o.QueuePollMs));
        try
        {
            do
            {
                var live = await admin.QueueDeclarePassiveAsync(Contract.LiveQueue, ct);
                var backfill = await admin.QueueDeclarePassiveAsync(Contract.BackfillQueue, ct);
                stats.QueueDepth(live.MessageCount, backfill.MessageCount);
            } while (await timer.WaitForNextTickAsync(ct));
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested) { }
        catch (Exception e)
        {
            Fail($"queue depth check failed: {e.Message}");
        }
    }

    private void Fail(string reason)
    {
        logger.LogError("{Reason}; stopping writer", reason);
        Environment.ExitCode = 1;
        lifetime.StopApplication();
    }
}
