using Microsoft.OpenApi;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System.Text;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddEndpointsApiExplorer();
builder.Services.AddSwaggerGen(options =>
{
    options.SwaggerDoc("v1", new OpenApiInfo
    {
        Title = "MicroServices RabbitMQ API",
        Version = "v1"
    });
});
builder.Services.AddSingleton(new ConnectionFactory
{
    HostName = builder.Configuration["RabbitMQ:Host"]
        ?? builder.Configuration["RabbitMQ:HostName"]
        ?? "localhost",
    Port = int.TryParse(builder.Configuration["RabbitMQ:Port"], out var port) ? port : 5672,
    UserName = builder.Configuration["RabbitMQ:UserName"] ?? "guest",
    Password = builder.Configuration["RabbitMQ:Password"] ?? "guest",
    VirtualHost = builder.Configuration["RabbitMQ:VirtualHost"] ?? "/"
});
builder.Services.AddHostedService<Consumer>();
var app = builder.Build();

if (app.Environment.IsDevelopment())
{
    app.UseSwagger();
    app.UseSwaggerUI();
}

app.MapGet("/health", () => Results.Ok(new HealthStatus("Healthy")))
    .WithName("GetHealth")
    .WithTags("Health")
    .WithSummary("Returns the API health status.");

// Publisher: POST /send?routingKey=order.created&message=hi
app.MapPost("/send", async (string routingKey, string message, ConnectionFactory f) =>
{
    await using var conn = await f.CreateConnectionAsync();
    await using var ch = await conn.CreateChannelAsync();
    await ch.ExchangeDeclareAsync("events", ExchangeType.Topic, durable: true);
    await ch.BasicPublishAsync("events", routingKey, Encoding.UTF8.GetBytes(message));
    return Results.Ok($"Sent {routingKey}: {message}");
});

app.Run();
//Consumer: runs in the background
class Consumer(ConnectionFactory factory, ILogger<Consumer> log) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        var conn = await factory.CreateConnectionAsync(ct);
        var ch = await conn.CreateChannelAsync(cancellationToken: ct);
        await ch.ExchangeDeclareAsync("events", ExchangeType.Topic, durable: true, cancellationToken: ct);

        await Listen(ch, "orders-queue", "order.*", ct);
        await Listen(ch, "audit-queue", "#", ct);
    }

    async Task Listen(IChannel ch, string queue, string pattern, CancellationToken ct)
    {
        await ch.QueueDeclareAsync(queue, true, false, false, cancellationToken: ct);
        await ch.QueueBindAsync(queue, "events", pattern, cancellationToken: ct);

        var consumer = new AsyncEventingBasicConsumer(ch);
        consumer.ReceivedAsync += async (_, ea) =>
        {
            var msg = Encoding.UTF8.GetString(ea.Body.ToArray());
            log.LogInformation("[{Queue}] {Key}: {Msg}", queue, ea.RoutingKey, msg);
            await ch.BasicAckAsync(ea.DeliveryTag, false);
        };
        await ch.BasicConsumeAsync(queue, false, consumer, ct);
    }
}

record HealthStatus(string Status);
