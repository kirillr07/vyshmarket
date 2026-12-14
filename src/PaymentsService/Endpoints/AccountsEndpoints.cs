using Microsoft.EntityFrameworkCore;
using Npgsql;
using VyshMarket.PaymentsService.Contracts;
using VyshMarket.PaymentsService.Data;
using VyshMarket.PaymentsService.Models;

namespace VyshMarket.PaymentsService.Endpoints;

public static class AccountsEndpoints
{
    public static IEndpointRouteBuilder MapAccountsEndpoints(this IEndpointRouteBuilder app)
    {
        var group = app.MapGroup("/api/accounts")
            .WithTags("Accounts");

        group.MapPost("/", CreateAccount)
            .WithName("CreateAccount")
            .WithSummary("Создать счет пользователя");

        group.MapPost("/{userId}/top-up", TopUpAccount)
            .WithName("TopUpAccount")
            .WithSummary("Пополнить счет пользователя");

        group.MapGet("/{userId}", GetAccountBalance)
            .WithName("GetAccountBalance")
            .WithSummary("Посмотреть баланс счета пользователя");

        return app;
    }

    private static async Task<IResult> CreateAccount(
        CreateAccountRequest request,
        PaymentsDbContext db,
        CancellationToken ct)
    {
        if (string.IsNullOrWhiteSpace(request.UserId))
        {
            return Results.BadRequest(new { error = "UserId не может быть пустым." });
        }

        var normalizedUserId = request.UserId.Trim();
        var account = new Account
        {
            Id = Guid.NewGuid(),
            UserId = normalizedUserId,
            Balance = 0m,
            CreatedAt = DateTimeOffset.UtcNow
        };

        db.Accounts.Add(account);

        try
        {
            await db.SaveChangesAsync(ct);
        }
        catch (DbUpdateException ex) when (ex.InnerException is PostgresException { SqlState: PostgresErrorCodes.UniqueViolation })
        {
            return Results.Conflict(new { error = $"У пользователя '{normalizedUserId}' уже существует счет." });
        }

        return Results.Created($"/api/accounts/{Uri.EscapeDataString(account.UserId)}", ToResponse(account));
    }

    private static async Task<IResult> TopUpAccount(
        string userId,
        TopUpAccountRequest request,
        PaymentsDbContext db,
        CancellationToken ct)
    {
        if (string.IsNullOrWhiteSpace(userId))
        {
            return Results.BadRequest(new { error = "UserId не может быть пустым." });
        }

        if (request.Amount <= 0)
        {
            return Results.BadRequest(new { error = "Сумма пополнения должна быть больше нуля." });
        }

        var normalizedUserId = userId.Trim();
        var affectedRows = await db.Accounts
            .Where(a => a.UserId == normalizedUserId)
            .ExecuteUpdateAsync(
                setters => setters.SetProperty(a => a.Balance, a => a.Balance + request.Amount),
                ct);

        if (affectedRows == 0)
        {
            return Results.NotFound(new { error = $"Счет для пользователя '{normalizedUserId}' не найден." });
        }

        var updatedAccount = await db.Accounts
            .AsNoTracking()
            .FirstAsync(a => a.UserId == normalizedUserId, ct);

        return Results.Ok(ToResponse(updatedAccount));
    }

    private static async Task<IResult> GetAccountBalance(
        string userId,
        PaymentsDbContext db,
        CancellationToken ct)
    {
        if (string.IsNullOrWhiteSpace(userId))
        {
            return Results.BadRequest(new { error = "UserId не может быть пустым." });
        }

        var normalizedUserId = userId.Trim();
        var account = await db.Accounts
            .AsNoTracking()
            .FirstOrDefaultAsync(a => a.UserId == normalizedUserId, ct);

        if (account is null)
        {
            return Results.NotFound(new { error = $"Счет для пользователя '{normalizedUserId}' не найден." });
        }

        return Results.Ok(ToResponse(account));
    }

    private static AccountResponse ToResponse(Account account) =>
        new(account.Id, account.UserId, account.Balance, account.CreatedAt);
}
