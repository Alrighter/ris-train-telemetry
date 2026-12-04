using System.Text.Json;
using System.Threading.Channels;
using RabbitMQ.Client;
using Telemetry.Contracts;

namespace Telemetry.Ingest;

public sealed class QueuePublisher : IAsyncDisposable
{
    private static readonly BasicProperties Persistent = new() { Persistent = true, ContentType = "application/json" };

    private readonly IConnection _connection;
    private readonly IChannel _admin;
    private readonly SemaphoreSlim _adminLock = new(1, 1);
    private readonly Channel<IChannel> _pool;
    private readonly List<IChannel> _all;

    private QueuePublisher(IConnection connection, IChannel admin, List<IChannel> channels)
    {
        _connection = connection;
        _admin = admin;
        _all = channels;
        _pool = Channel.CreateUnbounded<IChannel>();
        foreach (var c in channels) _pool.Writer.TryWrite(c);
    }

    public static async Task<QueuePublisher> CreateAsync(string host, int channels)
    {
        var connection = await new ConnectionFactory { HostName = host }.CreateConnectionAsync("telemetry-ingest");
        var admin = await connection.CreateChannelAsync();
        await admin.QueueDeclareAsync(Contract.LiveQueue, durable: true, exclusive: false, autoDelete: false);
        await admin.QueueDeclareAsync(Contract.BackfillQueue, durable: true, exclusive: false, autoDelete: false);

        var options = new CreateChannelOptions(
            publisherConfirmationsEnabled: true,
            publisherConfirmationTrackingEnabled: true);
        var publishers = new List<IChannel>();
        for (var i = 0; i < channels; i++)
            publishers.Add(await connection.CreateChannelAsync(options));

        return new QueuePublisher(connection, admin, publishers);
    }

    public async Task PublishAsync(IReadOnlyList<(string Queue, TelemetryMessage Message)> items, Action<string, TelemetryMessage> confirmed)
    {
        var channel = await _pool.Reader.ReadAsync();
        try
        {
            var pending = new List<Task>(items.Count);
            foreach (var (queue, message) in items)
            {
                var body = JsonSerializer.SerializeToUtf8Bytes(message, Contract.Json);
                pending.Add(channel.BasicPublishAsync("", queue, false, Persistent, body).AsTask());
            }

            for (var i = 0; i < pending.Count; i++)
            {
                await pending[i];
                confirmed(items[i].Queue, items[i].Message);
            }
        }
        finally
        {
            _pool.Writer.TryWrite(channel);
        }
    }

    public async Task<(long Live, long Backfill)> GetDepthAsync(CancellationToken ct)
    {
        await _adminLock.WaitAsync(ct);
        try
        {
            var live = await _admin.QueueDeclarePassiveAsync(Contract.LiveQueue, ct);
            var backfill = await _admin.QueueDeclarePassiveAsync(Contract.BackfillQueue, ct);
            return (live.MessageCount, backfill.MessageCount);
        }
        finally
        {
            _adminLock.Release();
        }
    }

    public async ValueTask DisposeAsync()
    {
        foreach (var c in _all) await c.CloseAsync();
        await _admin.CloseAsync();
        await _connection.CloseAsync();
    }
}
