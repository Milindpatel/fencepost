FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /source
COPY . .
RUN dotnet publish src/Fencepost.Server -c Release -o /out/server \
 && dotnet publish src/Fencepost.Cli -c Release -o /out/cli

FROM mcr.microsoft.com/dotnet/aspnet:10.0
WORKDIR /app
COPY --from=build /out .
RUN mkdir /data && chown $APP_UID /data
USER $APP_UID
VOLUME /data
ENV Fencepost__DataDir=/data ASPNETCORE_URLS=http://+:7070 FENCEPOST_URL=http://localhost:7070
EXPOSE 7070
HEALTHCHECK --interval=15s --timeout=10s --start-period=5s CMD ["dotnet", "/app/cli/fencepost.dll", "topics"]
WORKDIR /app/server
ENTRYPOINT ["dotnet", "/app/server/Fencepost.Server.dll"]
