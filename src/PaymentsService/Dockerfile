FROM mcr.microsoft.com/dotnet/sdk:9.0 AS build
WORKDIR /src

COPY src/Contracts/VyshMarket.Contracts.csproj src/Contracts/
COPY src/PaymentsService/VyshMarket.PaymentsService.csproj src/PaymentsService/
RUN dotnet restore src/PaymentsService/VyshMarket.PaymentsService.csproj

COPY src/Contracts/ src/Contracts/
COPY src/PaymentsService/ src/PaymentsService/
RUN dotnet publish src/PaymentsService/VyshMarket.PaymentsService.csproj -c Release -o /app/publish --no-restore

FROM mcr.microsoft.com/dotnet/aspnet:9.0 AS runtime
WORKDIR /app
COPY --from=build /app/publish .
EXPOSE 8080
ENTRYPOINT ["dotnet", "VyshMarket.PaymentsService.dll"]
