using Microsoft.EntityFrameworkCore;
using VyshMarket.PaymentsService.Data;
using VyshMarket.PaymentsService.Endpoints;
using VyshMarket.PaymentsService.Workers;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddEndpointsApiExplorer();
builder.Services.AddSwaggerGen();

var connectionString = builder.Configuration.GetConnectionString("PaymentsDb")
    ?? throw new InvalidOperationException("Connection string 'PaymentsDb' is not configured.");

builder.Services.AddDbContext<PaymentsDbContext>(options =>
    options.UseNpgsql(connectionString));

builder.Services.AddHostedService<PaymentRequestConsumerWorker>();
builder.Services.AddHostedService<InboxProcessorWorker>();
builder.Services.AddHostedService<OutboxPublisherWorker>();

var app = builder.Build();

await EnsureDatabaseCreatedAsync(app.Services);

if (app.Environment.IsDevelopment())
{
    app.UseSwagger();
    app.UseSwaggerUI();
}

app.MapAccountsEndpoints();

app.Run();

static async Task EnsureDatabaseCreatedAsync(IServiceProvider services)
{
    const int maxAttempts = 5;
    for (var attempt = 1; attempt <= maxAttempts; attempt++)
    {
        try
        {
            using var scope = services.CreateScope();
            var db = scope.ServiceProvider.GetRequiredService<PaymentsDbContext>();
            await db.Database.EnsureCreatedAsync();
            return;
        }
        catch when (attempt < maxAttempts)
        {
            await Task.Delay(TimeSpan.FromSeconds(2));
        }
    }
}
