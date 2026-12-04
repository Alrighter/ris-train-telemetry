var builder = WebApplication.CreateBuilder(args);
builder.WebHost.UseUrls(builder.Configuration["urls"] ?? "http://localhost:5200");
var app = builder.Build();

app.MapGet("/health", () => Results.Ok("ok"));

app.MapGet("/api/trains/{id}/state", (string id) => Results.StatusCode(StatusCodes.Status501NotImplemented));

app.MapGet("/api/trains/{id}/history", (string id, DateTimeOffset? from, DateTimeOffset? to) =>
    Results.StatusCode(StatusCodes.Status501NotImplemented));

app.Run();
