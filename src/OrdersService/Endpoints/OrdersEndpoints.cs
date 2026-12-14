using System.Text.Json;
using Microsoft.EntityFrameworkCore;
using VyshMarket.Contracts;
using VyshMarket.Contracts.Events;
using VyshMarket.OrdersService.Contracts;
using VyshMarket.OrdersService.Data;
using VyshMarket.OrdersService.Models;

namespace VyshMarket.OrdersService.Endpoints;

public static class OrdersEndpoints
{
    public static IEndpointRouteBuilder MapOrdersEndpoints(this IEndpointRouteBuilder app)
    {
        var group = app.MapGroup("/api/orders")
            .WithTags("Orders");

        group.MapPost("/", CreateOrder)
            .WithName("CreateOrder")
            .WithSummary("Создать заказ и поставить задачу на оплату в Outbox");

        group.MapGet("/", GetOrders)
            .WithName("GetOrders")
            .WithSummary("Просмотреть список заказов (можно отфильтровать по userId)");

        group.MapGet("/{orderId:guid}", GetOrderById)
            .WithName("GetOrderById")
            .WithSummary("Просмотреть статус отдельного заказа");

        return app;
    }

    private static async Task<IResult> CreateOrder(
        CreateOrderRequest request,
        OrdersDbContext db,
        CancellationToken ct)
    {
        if (string.IsNullOrWhiteSpace(request.UserId))
        {
            return Results.BadRequest(new { error = "UserId не может быть пустым." });
        }

        if (request.Amount <= 0)
        {
            return Results.BadRequest(new { error = "Сумма заказа должна быть больше нуля." });
        }

        var now = DateTimeOffset.UtcNow;
        var order = new Order
        {
            Id = Guid.NewGuid(),
            UserId = request.UserId.Trim(),
            Amount = request.Amount,
            Description = request.Description?.Trim() ?? string.Empty,
            Status = OrderStatus.New,
            CreatedAt = now
        };

        var messageId = Guid.NewGuid();
        var paymentRequestedEvent = new OrderPaymentRequestedEvent(
            MessageId: messageId,
            OrderId: order.Id,
            UserId: order.UserId,
            Amount: order.Amount,
            CreatedAt: now);

        var outboxMessage = new OutboxMessage
        {
            Id = messageId,
            Topic = KafkaTopics.PaymentRequests,
            Key = order.UserId,
            Payload = JsonSerializer.Serialize(paymentRequestedEvent),
            CreatedAt = now,
            ProcessedAt = null
        };

        await using var transaction = await db.Database.BeginTransactionAsync(ct);

        db.Orders.Add(order);
        db.OutboxMessages.Add(outboxMessage);
        await db.SaveChangesAsync(ct);

        await transaction.CommitAsync(ct);

        return Results.Created($"/api/orders/{order.Id}", ToResponse(order));
    }

    private static async Task<IResult> GetOrders(
        string? userId,
        OrdersDbContext db,
        CancellationToken ct)
    {
        var query = db.Orders.AsNoTracking();

        if (!string.IsNullOrWhiteSpace(userId))
        {
            var normalizedUserId = userId.Trim();
            query = query.Where(o => o.UserId == normalizedUserId);
        }

        var orders = await query
            .OrderByDescending(o => o.CreatedAt)
            .ToListAsync(ct);

        return Results.Ok(orders.Select(ToResponse));
    }

    private static async Task<IResult> GetOrderById(
        Guid orderId,
        OrdersDbContext db,
        CancellationToken ct)
    {
        var order = await db.Orders
            .AsNoTracking()
            .FirstOrDefaultAsync(o => o.Id == orderId, ct);

        if (order is null)
        {
            return Results.NotFound(new { error = $"Заказ '{orderId}' не найден." });
        }

        return Results.Ok(ToResponse(order));
    }

    private static OrderResponse ToResponse(Order order) =>
        new(
            order.Id,
            order.UserId,
            order.Amount,
            order.Description,
            order.Status.ToString().ToUpperInvariant(),
            order.CreatedAt);
}
