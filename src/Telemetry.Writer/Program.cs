using Telemetry.Writer;

var builder = WebApplication.CreateBuilder(args);
builder.WebHost.UseUrls(builder.Configuration["urls"] ?? "http://localhost:5300");
builder.Logging.AddFilter("Microsoft.AspNetCore", LogLevel.Warning);
builder.Logging.AddFilter("Microsoft.Hosting", LogLevel.Warning);
builder.Services.Configure<WriterOptions>(builder.Configuration.GetSection("Writer"));
builder.Services.Configure<ClickHouseOptions>(builder.Configuration.GetSection("ClickHouse"));
builder.Services.Configure<PostgresOptions>(builder.Configuration.GetSection("Postgres"));
builder.Services.AddSingleton<WriterStats>();
builder.Services.AddSingleton<ClickHouseSink>();
builder.Services.AddSingleton<StateSink>();
builder.Services.AddHostedService<QueueConsumer>();
builder.Services.AddHostedService<StatsWriter>();

var app = builder.Build();

app.MapGet("/health", () => Results.Ok("ok"));
app.MapGet("/metrics", (WriterStats stats) => Results.Text(stats.ToPrometheus(), "text/plain; version=0.0.4"));

app.Run();
