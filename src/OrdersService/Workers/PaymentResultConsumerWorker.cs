using System.Text.Json;
using Confluent.Kafka;
using Microsoft.EntityFrameworkCore;
using VyshMarket.Contracts;
using VyshMarket.Contracts.Events;
using VyshMarket.OrdersService.Data;
using VyshMarket.OrdersService.Models;

namespace VyshMarket.OrdersService.Workers;
public sealed class PaymentResultConsumerWorker(
    IServiceScopeFactory scopeFactory,
    IConfiguration configuration,
    ILogger<PaymentResultConsumerWorker> logger) : BackgroundService
{
    private readonly string _bootstrapServers = configuration["Kafka:BootstrapServers"] ?? "localhost:9092";
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        await Task.Yield();

        var consumerConfig = new ConsumerConfig
        {
            BootstrapServers = _bootstrapServers,
            GroupId = "orders-service",
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = false
        };

        using var consumer = new ConsumerBuilder<string, string>(consumerConfig).Build();
        consumer.Subscribe(KafkaTopics.PaymentResults);

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                var consumeResult = consumer.Consume(stoppingToken);
                if (consumeResult?.Message is null)
                {
                    continue;
                }

                await HandleMessageAsync(consumeResult.Message.Value, stoppingToken);
                consumer.Commit(consumeResult);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (ConsumeException ex)
            {
                logger.LogWarning(ex, "Ошибка чтения из топика {Topic}", KafkaTopics.PaymentResults);
                await Task.Delay(1000, stoppingToken);
            }
            catch (Exception ex)
            {
                logger.LogError(ex, "Ошибка обработки результата оплаты из Kafka");
                await Task.Delay(2000, stoppingToken);
            }
        }

        consumer.Close();
    }

    private async Task HandleMessageAsync(string payload, CancellationToken ct)
    {
        var resultEvent = JsonSerializer.Deserialize<OrderPaymentResultEvent>(payload)
            ?? throw new InvalidOperationException("Не удалось десериализовать OrderPaymentResultEvent.");
        var newStatus = resultEvent.IsSuccess ? OrderStatus.Finished : OrderStatus.Cancelled;
        using var scope = scopeFactory.CreateScope();
        var db = scope.ServiceProvider.GetRequiredService<OrdersDbContext>();
        var updatedRows = await db.Orders
            .Where(o => o.Id == resultEvent.OrderId && o.Status == OrderStatus.New)
            .ExecuteUpdateAsync(
                setters => setters.SetProperty(o => o.Status, newStatus),
                ct);
        logger.LogInformation(
            "Результат оплаты для заказа {OrderId}: {Status} (обновлено строк: {UpdatedRows})",
            resultEvent.OrderId,
            newStatus,
            updatedRows);
    }
}
