FROM mcr.microsoft.com/dotnet/sdk:9.0 AS build
WORKDIR /src

COPY src/ApiGateway/VyshMarket.ApiGateway.csproj src/ApiGateway/
RUN dotnet restore src/ApiGateway/VyshMarket.ApiGateway.csproj

COPY src/ApiGateway/ src/ApiGateway/
RUN dotnet publish src/ApiGateway/VyshMarket.ApiGateway.csproj -c Release -o /app/publish --no-restore

FROM mcr.microsoft.com/dotnet/aspnet:9.0 AS runtime
WORKDIR /app
COPY --from=build /app/publish .
EXPOSE 8080
ENTRYPOINT ["dotnet", "VyshMarket.ApiGateway.dll"]
