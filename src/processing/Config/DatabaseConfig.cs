namespace RacingProcessor.Config;

public class DatabaseConfig
{
    public string ConnectionString { get; set; } = 
        "Host=localhost;Port=5432;Database=racing_db;Username=admin;Password=admin123";
    public int CommandTimeout { get; set; } = 30;
    public int MaxRetryAttempts { get; set; } = 3;
    public int RetryDelayMs { get; set; } = 1000;
}