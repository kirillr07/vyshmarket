using Confluent.Kafka;
using Microsoft.EntityFrameworkCore;
using VyshMarket.PaymentsService.Data;

namespace VyshMarket.PaymentsService.Workers;

public sealed class OutboxPublisherWorker(
    IServiceScopeFactory scopeFactory,
    IConfiguration configuration,
    ILogger<OutboxPublisherWorker> logger) : BackgroundService
{
    private readonly string _bootstrapServers = configuration["Kafka:BootstrapServers"] ?? "localhost:9092";

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var producerConfig = new ProducerConfig
        {
            BootstrapServers = _bootstrapServers,
            Acks = Acks.All,
            EnableIdempotence = true
        };

        using var producer = new ProducerBuilder<string, string>(producerConfig).Build();

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                var processedCount = await PublishBatchAsync(producer, stoppingToken);
                if (processedCount == 0)
                {
                    await Task.Delay(300, stoppingToken);
                }
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                logger.LogError(ex, "Ошибка при публикации результатов оплаты из Outbox в Kafka");
                await Task.Delay(2000, stoppingToken);
            }
        }
    }

    private async Task<int> PublishBatchAsync(IProducer<string, string> producer, CancellationToken ct)
    {
        using var scope = scopeFactory.CreateScope();
        var db = scope.ServiceProvider.GetRequiredService<PaymentsDbContext>();

        var pending = await db.OutboxMessages
            .Where(m => m.ProcessedAt == null)
            .OrderBy(m => m.CreatedAt)
            .Take(20)
            .ToListAsync(ct);

        if (pending.Count == 0)
        {
            return 0;
        }

        foreach (var message in pending)
        {
            await producer.ProduceAsync(
                message.Topic,
                new Message<string, string> { Key = message.Key, Value = message.Payload },
                ct);

            message.ProcessedAt = DateTimeOffset.UtcNow;
            await db.SaveChangesAsync(ct);

            logger.LogInformation("Отправлено событие {MessageId} в топик {Topic}", message.Id, message.Topic);
        }

        return pending.Count;
    }
}
