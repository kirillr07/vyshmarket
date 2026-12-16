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

using (var scope = app.Services.CreateScope())
{
    var db = scope.ServiceProvider.GetRequiredService<PaymentsDbContext>();
    await db.Database.EnsureCreatedAsync();
}

if (app.Environment.IsDevelopment())
{
    app.UseSwagger();
    app.UseSwaggerUI();
}

app.MapAccountsEndpoints();

app.Run();
