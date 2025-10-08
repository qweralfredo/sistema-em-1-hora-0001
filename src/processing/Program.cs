using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Configuration;
using System;
using System.IO;
using System.Linq;
using System.Threading.Tasks;
using RacingProcessor;
using RacingProcessor.Services;
using RacingProcessor.Config;

var builder = Host.CreateApplicationBuilder(args);

// Configuração
builder.Configuration
    .SetBasePath(Directory.GetCurrentDirectory())
    .AddJsonFile("appsettings.json", optional: true, reloadOnChange: true)
    .AddJsonFile($"appsettings.{builder.Environment.EnvironmentName}.json", optional: true, reloadOnChange: true)
    .AddEnvironmentVariables();

// Logging
builder.Logging.ClearProviders();
builder.Logging.AddConsole();
builder.Logging.AddDebug();

if (builder.Environment.IsDevelopment())
{
    builder.Logging.SetMinimumLevel(LogLevel.Debug);
}
else
{
    builder.Logging.SetMinimumLevel(LogLevel.Information);
}

// Configurações
builder.Services.Configure<KafkaConfig>(builder.Configuration.GetSection("Kafka"));
builder.Services.Configure<DatabaseConfig>(builder.Configuration.GetSection("Database"));
builder.Services.Configure<DuckDbConfig>(builder.Configuration.GetSection("DuckDB"));

// Serviços
builder.Services.AddScoped<IKafkaConsumerService, KafkaConsumerService>();
builder.Services.AddScoped<IDataProcessingService, DataProcessingService>();
builder.Services.AddScoped<IDuckDbService, DuckDbService>();
builder.Services.AddScoped<IPostgreSqlService, PostgreSqlService>();

// Worker principal
builder.Services.AddHostedService<RacingProcessorWorker>();

var host = builder.Build();

// Logging de inicialização
var logger = host.Services.GetRequiredService<ILogger<Program>>();

try
{
    logger.LogInformation("=== Racing Processor Starting ===");
    logger.LogInformation("Environment: {Environment}", builder.Environment.EnvironmentName);
    logger.LogInformation("Content Root: {ContentRoot}", builder.Environment.ContentRootPath);
    
    // Validar configurações
    await ValidateConfiguration(host.Services, logger);
    
    logger.LogInformation("Configurações validadas com sucesso");
    
    await host.RunAsync();
}
catch (Exception ex)
{
    logger.LogCritical(ex, "Falha crítica durante inicialização da aplicação");
    throw;
}
finally
{
    logger.LogInformation("=== Racing Processor Stopping ===");
}

// Método para validar configurações
static async Task ValidateConfiguration(IServiceProvider services, ILogger logger)
{
    try
    {
        logger.LogInformation("Validando configurações...");
        
        // Validar configuração do Kafka
        var kafkaConfig = services.GetRequiredService<IConfiguration>()
            .GetSection("Kafka").Get<KafkaConfig>();
        
        if (kafkaConfig == null || string.IsNullOrEmpty(kafkaConfig.BootstrapServers))
        {
            throw new InvalidOperationException("Configuração do Kafka não encontrada ou inválida");
        }
        
        logger.LogInformation("Kafka Bootstrap Servers: {Servers}", kafkaConfig.BootstrapServers);
        
        // Validar configuração do banco de dados
        var dbConfig = services.GetRequiredService<IConfiguration>()
            .GetSection("Database").Get<DatabaseConfig>();
        
        if (dbConfig == null || string.IsNullOrEmpty(dbConfig.ConnectionString))
        {
            throw new InvalidOperationException("Configuração do banco de dados não encontrada ou inválida");
        }
        
        logger.LogInformation("Database Host: {Host}", 
            ExtractHostFromConnectionString(dbConfig.ConnectionString));
        
        // Validar configuração do DuckDB
        var duckDbConfig = services.GetRequiredService<IConfiguration>()
            .GetSection("DuckDB").Get<DuckDbConfig>();
        
        if (duckDbConfig == null || string.IsNullOrEmpty(duckDbConfig.DatabasePath))
        {
            throw new InvalidOperationException("Configuração do DuckDB não encontrada ou inválida");
        }
        
        logger.LogInformation("DuckDB Database Path: {Path}", duckDbConfig.DatabasePath);
        
        // Testar conectividade (opcional em desenvolvimento)
        if (Environment.GetEnvironmentVariable("ASPNETCORE_ENVIRONMENT") != "Development")
        {
            await TestConnectivity(services, logger);
        }
        
        logger.LogInformation("Todas as configurações validadas com sucesso");
    }
    catch (Exception ex)
    {
        logger.LogError(ex, "Erro durante validação de configurações");
        throw;
    }
}

static async Task TestConnectivity(IServiceProvider services, ILogger logger)
{
    try
    {
        logger.LogInformation("Testando conectividade...");
        
        // Testar PostgreSQL
        using (var scope = services.CreateScope())
        {
            var postgresService = scope.ServiceProvider.GetRequiredService<IPostgreSqlService>();
            var isConnected = await postgresService.TestConnectionAsync();
            
            if (!isConnected)
            {
                logger.LogWarning("Não foi possível conectar ao PostgreSQL");
            }
            else
            {
                logger.LogInformation("Conexão com PostgreSQL validada");
            }
        }
        
        // Testar DuckDB
        using (var scope = services.CreateScope())
        {
            var duckDbService = scope.ServiceProvider.GetRequiredService<IDuckDbService>();
            await duckDbService.InitializeAsync();
            logger.LogInformation("Conexão com DuckDB validada");
        }
        
        logger.LogInformation("Testes de conectividade concluídos");
    }
    catch (Exception ex)
    {
        logger.LogWarning(ex, "Falha nos testes de conectividade - prosseguindo mesmo assim");
    }
}

static string ExtractHostFromConnectionString(string connectionString)
{
    try
    {
        var parts = connectionString.Split(';');
        var hostPart = parts.FirstOrDefault(p => p.Trim().StartsWith("Host=", StringComparison.OrdinalIgnoreCase));
        return hostPart?.Split('=')[1] ?? "unknown";
    }
    catch
    {
        return "unknown";
    }
}