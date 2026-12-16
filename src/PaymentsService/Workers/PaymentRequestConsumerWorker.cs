using System.Text.Json;
using Confluent.Kafka;
using Microsoft.EntityFrameworkCore;
using Npgsql;
using VyshMarket.Contracts;
using VyshMarket.Contracts.Events;
using VyshMarket.PaymentsService.Data;
using VyshMarket.PaymentsService.Models;

namespace VyshMarket.PaymentsService.Workers;

public sealed class PaymentRequestConsumerWorker(
    IServiceScopeFactory scopeFactory,
    IConfiguration configuration,
    ILogger<PaymentRequestConsumerWorker> logger) : BackgroundService
{
    private readonly string _bootstrapServers = configuration["Kafka:BootstrapServers"] ?? "localhost:9092";

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        await Task.Yield();

        var consumerConfig = new ConsumerConfig
        {
            BootstrapServers = _bootstrapServers,
            GroupId = "payments-service",
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = false
        };

        using var consumer = new ConsumerBuilder<string, string>(consumerConfig).Build();
        consumer.Subscribe(KafkaTopics.PaymentRequests);

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                var consumeResult = consumer.Consume(stoppingToken);
                if (consumeResult?.Message is null)
                {
                    continue;
                }

                await SaveToInboxAsync(consumeResult.Message.Value, stoppingToken);
                consumer.Commit(consumeResult);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (ConsumeException ex)
            {
                logger.LogWarning(ex, "Ошибка чтения из топика {Topic}", KafkaTopics.PaymentRequests);
                await Task.Delay(1000, stoppingToken);
            }
            catch (Exception ex)
            {
                logger.LogError(ex, "Ошибка сохранения задачи на оплату в Inbox");
                await Task.Delay(2000, stoppingToken);
            }
        }

        consumer.Close();
    }

    private async Task SaveToInboxAsync(string payload, CancellationToken ct)
    {
        var paymentEvent = JsonSerializer.Deserialize<OrderPaymentRequestedEvent>(payload)
            ?? throw new InvalidOperationException("Не удалось десериализовать OrderPaymentRequestedEvent.");

        using var scope = scopeFactory.CreateScope();
        var db = scope.ServiceProvider.GetRequiredService<PaymentsDbContext>();

        db.InboxMessages.Add(new InboxMessage
        {
            Id = paymentEvent.MessageId,
            OrderId = paymentEvent.OrderId,
            Payload = payload,
            ReceivedAt = DateTimeOffset.UtcNow,
            ProcessedAt = null
        });

        try
        {
            await db.SaveChangesAsync(ct);
            logger.LogInformation("Задача на оплату заказа {OrderId} сохранена в Inbox", paymentEvent.OrderId);
        }
        catch (DbUpdateException ex) when (ex.InnerException is PostgresException { SqlState: PostgresErrorCodes.UniqueViolation })
        {
            logger.LogWarning("Дубликат задачи на оплату для заказа {OrderId} проигнорирован", paymentEvent.OrderId);
        }
    }
}
