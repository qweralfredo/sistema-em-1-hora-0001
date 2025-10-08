namespace RacingProcessor.Config;

public class DuckDbConfig
{
    public string DatabasePath { get; set; } = "./data/analytics.duckdb";
    public int MaxConnections { get; set; } = 10;
    public bool CreateIfNotExists { get; set; } = true;
    public string TempDirectory { get; set; } = "./temp";
    public long MemoryLimitMB { get; set; } = 1024;
}