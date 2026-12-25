# syntax=docker/dockerfile:1
# One build stage, three images: --target api | worker | bank
FROM --platform=$BUILDPLATFORM mcr.microsoft.com/dotnet/sdk:10.0 AS build
ARG TARGETARCH
WORKDIR /src
# Restore first, from the project files only, so this layer is reused until a dependency changes.
COPY Directory.Build.props Directory.Packages.props ./
COPY src/Payments.Core/Payments.Core.csproj src/Payments.Core/
COPY src/Payments.Api/Payments.Api.csproj src/Payments.Api/
COPY src/Payments.Worker/Payments.Worker.csproj src/Payments.Worker/
COPY src/Bank.Simulator/Bank.Simulator.csproj src/Bank.Simulator/
RUN --mount=type=cache,target=/root/.nuget/packages \
    for p in Payments.Api Payments.Worker Bank.Simulator; do dotnet restore src/$p -a $TARGETARCH || exit 1; done
COPY src/ src/
RUN --mount=type=cache,target=/root/.nuget/packages \
    dotnet publish src/Payments.Api -c Release -a $TARGETARCH --no-restore -o /out/api && \
    dotnet publish src/Payments.Worker -c Release -a $TARGETARCH --no-restore -o /out/worker && \
    dotnet publish src/Bank.Simulator -c Release -a $TARGETARCH --no-restore -o /out/bank

FROM mcr.microsoft.com/dotnet/aspnet:10.0-alpine AS base
WORKDIR /app
ENV ASPNETCORE_HTTP_PORTS=8080
EXPOSE 8080
USER $APP_UID

FROM base AS api
COPY --from=build /out/api .
ENTRYPOINT ["dotnet", "Payments.Api.dll"]

FROM base AS worker
COPY --from=build /out/worker .
# Not the API's port: after a restart Docker may hand a worker the address an API instance had, and a
# gateway still holding that address must get "connection refused", not a 404 from the worker's health server.
ENV ASPNETCORE_HTTP_PORTS=8081
EXPOSE 8081
ENTRYPOINT ["dotnet", "Payments.Worker.dll"]

FROM base AS bank
COPY --from=build /out/bank .
ENTRYPOINT ["dotnet", "Bank.Simulator.dll"]
