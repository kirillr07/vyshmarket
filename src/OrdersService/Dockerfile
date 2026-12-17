FROM mcr.microsoft.com/dotnet/sdk:9.0 AS build
WORKDIR /src

COPY src/Contracts/VyshMarket.Contracts.csproj src/Contracts/
COPY src/OrdersService/VyshMarket.OrdersService.csproj src/OrdersService/
RUN dotnet restore src/OrdersService/VyshMarket.OrdersService.csproj

COPY src/Contracts/ src/Contracts/
COPY src/OrdersService/ src/OrdersService/
RUN dotnet publish src/OrdersService/VyshMarket.OrdersService.csproj -c Release -o /app/publish --no-restore

FROM mcr.microsoft.com/dotnet/aspnet:9.0 AS runtime
WORKDIR /app
COPY --from=build /app/publish .
EXPOSE 8080
ENTRYPOINT ["dotnet", "VyshMarket.OrdersService.dll"]
