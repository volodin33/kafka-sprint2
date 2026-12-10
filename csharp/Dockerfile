# syntax=docker/dockerfile:1

FROM mcr.microsoft.com/dotnet/sdk:10.0 AS sdk
WORKDIR /src

FROM sdk AS worker-build
WORKDIR /src/Chat.StreamWorker
COPY src/Chat.StreamWorker/Chat.StreamWorker.csproj ./
RUN dotnet restore Chat.StreamWorker.csproj
COPY src/Chat.StreamWorker/ ./
COPY src/Shared/ /src/Shared/
RUN dotnet publish Chat.StreamWorker.csproj --no-restore -c Release -o /publish

FROM sdk AS api-build
WORKDIR /src/Chat.Api
COPY src/Chat.Api/Chat.Api.csproj ./
RUN dotnet restore Chat.Api.csproj
COPY src/Chat.Api/ ./
COPY src/Shared/ /src/Shared/
RUN dotnet publish Chat.Api.csproj --no-restore -c Release -o /publish

FROM mcr.microsoft.com/dotnet/aspnet:10.0 AS runtime
WORKDIR /app
# Docker copies the directory ownership into each newly attached empty volume.
RUN install -d -o app -g app /app/state
USER app

FROM runtime AS worker
COPY --from=worker-build /publish/ ./
EXPOSE 5081
ENTRYPOINT ["dotnet", "Chat.StreamWorker.dll"]

FROM runtime AS api
COPY --from=api-build /publish/ ./
EXPOSE 8080
ENTRYPOINT ["dotnet", "Chat.Api.dll"]
