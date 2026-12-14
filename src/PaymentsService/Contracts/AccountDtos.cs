namespace VyshMarket.PaymentsService.Contracts;

public sealed record CreateAccountRequest(string UserId);

public sealed record TopUpAccountRequest(decimal Amount);

public sealed record AccountResponse(
    Guid Id,
    string UserId,
    decimal Balance,
    DateTimeOffset CreatedAt);
