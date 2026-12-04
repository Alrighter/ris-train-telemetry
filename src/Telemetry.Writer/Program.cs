using System.Text;
using System.Text.Json;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using Telemetry.Contracts;

var rabbitHost = Environment.GetEnvironmentVariable("RABBIT_HOST") ?? "localhost";
var chUrl = Environment.GetEnvironmentVariable("CLICKHOUSE_URL") ?? "http://localhost:8123";

var ch = new HttpClient { BaseAddress = new Uri(chUrl) };
ch.DefaultRequestHeaders.Add("X-ClickHouse-User", "telemetry");
ch.DefaultRequestHeaders.Add("X-ClickHouse-Key", "telemetry");
const string insertSql = "/?date_time_input_format=best_effort&query=" +
                         "INSERT%20INTO%20telemetry.telemetry_raw%20FORMAT%20JSONEachRow";

await using var connection = await new ConnectionFactory { HostName = rabbitHost }.CreateConnectionAsync();
await using var channel = await connection.CreateChannelAsync();
await channel.QueueDeclareAsync(Contract.LiveQueue, true, false, false);
await channel.QueueDeclareAsync(Contract.BackfillQueue, true, false, false);
await channel.BasicQosAsync(0, 1, false);

long written = 0;
var consumer = new AsyncEventingBasicConsumer(channel);
consumer.ReceivedAsync += async (_, ea) =>
{
    var msg = JsonSerializer.Deserialize<TelemetryMessage>(ea.Body.Span, Contract.Json)!;
    var row = JsonSerializer.Serialize(msg, Contract.Json);

    var resp = await ch.PostAsync(insertSql, new StringContent(row, Encoding.UTF8));
    if (!resp.IsSuccessStatusCode)
    {
        Console.WriteLine($"ClickHouse error {(int)resp.StatusCode}: {await resp.Content.ReadAsStringAsync()}");
        await channel.BasicNackAsync(ea.DeliveryTag, false, requeue: true);
        await Task.Delay(1000);
        return;
    }

    await channel.BasicAckAsync(ea.DeliveryTag, false);
    if (++written % 100 == 0) Console.WriteLine($"{DateTime.Now:HH:mm:ss} written={written}");
};
await channel.BasicConsumeAsync(Contract.LiveQueue, false, consumer);
await channel.BasicConsumeAsync(Contract.BackfillQueue, false, consumer);

Console.WriteLine($"Writer: rabbit={rabbitHost} clickhouse={chUrl}");
await Task.Delay(Timeout.Infinite);
