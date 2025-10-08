# Build stage
FROM mcr.microsoft.com/dotnet/sdk:8.0 AS build
WORKDIR /src

# Copy project file and restore dependencies
COPY *.csproj .
RUN dotnet restore

# Copy source code and build
COPY . .
RUN dotnet build -c Release -o /app/build

# Publish stage
FROM build AS publish
RUN dotnet publish -c Release -o /app/publish

# Runtime stage
FROM mcr.microsoft.com/dotnet/aspnet:8.0 AS runtime
WORKDIR /app

# Install DuckDB dependencies
RUN apt-get update && apt-get install -y \
    wget \
    unzip \
    curl \
    libc6-dev \
    && rm -rf /var/lib/apt/lists/*

# Download and install DuckDB native library
RUN wget -q https://github.com/duckdb/duckdb/releases/download/v0.9.2/libduckdb-linux-amd64.zip -O /tmp/libduckdb.zip \
    && unzip /tmp/libduckdb.zip -d /tmp \
    && cp /tmp/libduckdb.so /usr/lib/x86_64-linux-gnu/ \
    && ldconfig \
    && rm -rf /tmp/libduckdb*

# Create data and temp directories
RUN mkdir -p /app/data /app/temp
RUN chmod 755 /app/data /app/temp

# Copy published application
COPY --from=publish /app/publish .

# Set environment variables
ENV ASPNETCORE_ENVIRONMENT=Production
ENV DOTNET_RUNNING_IN_CONTAINER=true

# Expose port (if needed for health checks)
EXPOSE 8080

# Create non-root user
RUN groupadd -r appuser && useradd -r -g appuser appuser
RUN chown -R appuser:appuser /app
USER appuser

# Entry point
ENTRYPOINT ["dotnet", "RacingProcessor.dll"]