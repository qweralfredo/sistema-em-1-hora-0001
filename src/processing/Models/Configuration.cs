using System.Collections.Generic;

namespace RacingProcessor.Models;

public class KafkaOptions
{
    public string BootstrapServers { get; set; } = "localhost:9092";
    public string GroupId { get; set; } = "racing-processor";
    public List<string> Topics { get; set; } = new() { "racing-events", "pilot-events", "motorcycle-events" };
    public int CommitIntervalMs { get; set; } = 5000;
    public bool EnableAutoCommit { get; set; } = true;
}

public class DatabaseOptions
{
    public string Host { get; set; } = "localhost";
    public int Port { get; set; } = 5432;
    public string Database { get; set; } = "racing_system";
    public string Username { get; set; } = "postgres";
    public string Password { get; set; } = "postgres123";
    
    public string ConnectionString => 
        $"Host={Host};Port={Port};Database={Database};Username={Username};Password={Password}";
}

public class DuckDbOptions
{
    public string DatabasePath { get; set; } = "./data/racing.duckdb";
    public int BatchSize { get; set; } = 1000;
    public bool EnableInMemoryProcessing { get; set; } = true;
}