using System.Text.Json;
using Microsoft.EntityFrameworkCore;
using VyshMarket.Contracts;
using VyshMarket.Contracts.Events;
using VyshMarket.PaymentsService.Data;
using VyshMarket.PaymentsService.Models;

namespace VyshMarket.PaymentsService.Workers;

public sealed class InboxProcessorWorker(
    IServiceScopeFactory scopeFactory,
    ILogger<InboxProcessorWorker> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                var processedCount = await ProcessBatchAsync(stoppingToken);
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
                logger.LogError(ex, "Ошибка при обработке сообщений из Inbox");
                await Task.Delay(2000, stoppingToken);
            }
        }
    }

    private async Task<int> ProcessBatchAsync(CancellationToken ct)
    {
        using var scope = scopeFactory.CreateScope();
        var db = scope.ServiceProvider.GetRequiredService<PaymentsDbContext>();
        var pending = await db.InboxMessages
            .Where(m => m.ProcessedAt == null)
            .OrderBy(m => m.ReceivedAt)
            .Take(20)
            .ToListAsync(ct);

        if (pending.Count == 0)
        {
            return 0;
        }

        foreach (var inboxMessage in pending)
        {
            await ProcessSingleMessageAsync(db, inboxMessage, ct);
        }

        return pending.Count;
    }

    private async Task ProcessSingleMessageAsync(
        PaymentsDbContext db,
        InboxMessage inboxMessage,
        CancellationToken ct)
    {
        var paymentEvent = JsonSerializer.Deserialize<OrderPaymentRequestedEvent>(inboxMessage.Payload)
            ?? throw new InvalidOperationException($"Не удалось десериализовать InboxMessage {inboxMessage.Id}.");

        await using var transaction = await db.Database.BeginTransactionAsync(ct);
        bool isSuccess;
        string? failureReason = null;
        if (paymentEvent.Amount <= 0)
        {
            isSuccess = false;
            failureReason = "Сумма оплаты должна быть больше нуля.";
        }
        else
        {
            var deductedRows = await db.Accounts
                .Where(a => a.UserId == paymentEvent.UserId && a.Balance >= paymentEvent.Amount)
                .ExecuteUpdateAsync(
                    setters => setters.SetProperty(a => a.Balance, a => a.Balance - paymentEvent.Amount),
                    ct);

            if (deductedRows == 1)
            {
                isSuccess = true;
            }
            else
            {
                isSuccess = false;
                var accountExists = await db.Accounts.AnyAsync(a => a.UserId == paymentEvent.UserId, ct);
                failureReason = accountExists
                    ? "Недостаточно средств на счете."
                    : "Счет пользователя не найден.";
            }
        }

        var now = DateTimeOffset.UtcNow;
        inboxMessage.ProcessedAt = now;

        var resultMessageId = Guid.NewGuid();
        var resultEvent = new OrderPaymentResultEvent(
            MessageId: resultMessageId,
            OrderId: paymentEvent.OrderId,
            IsSuccess: isSuccess,
            FailureReason: failureReason,
            ProcessedAt: now);

        db.OutboxMessages.Add(new OutboxMessage
        {
            Id = resultMessageId,
            Topic = KafkaTopics.PaymentResults,
            Key = paymentEvent.OrderId.ToString(),
            Payload = JsonSerializer.Serialize(resultEvent),
            CreatedAt = now,
            ProcessedAt = null
        });

        await db.SaveChangesAsync(ct);
        await transaction.CommitAsync(ct);

        logger.LogInformation(
            "Обработана оплата заказа {OrderId} (UserId={UserId}, Amount={Amount}): IsSuccess={IsSuccess}, Reason={Reason}",
            paymentEvent.OrderId,
            paymentEvent.UserId,
            paymentEvent.Amount,
            isSuccess,
            failureReason ?? "-");
    }
}
