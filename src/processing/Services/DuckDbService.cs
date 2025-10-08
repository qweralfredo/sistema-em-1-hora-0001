using DuckDB.NET.Data;
using Microsoft.Extensions.Options;
using Microsoft.Extensions.Logging;
using RacingProcessor.Models;
using RacingProcessor.Config;
using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading.Tasks;
using System.Text.Json;

namespace RacingProcessor.Services;

public interface IDuckDbService
{
    Task InitializeAsync();
    Task<bool> InsertEventAsync(ProcessedEvent processedEvent);
    Task<List<Dictionary<string, object>>> ExecuteQueryAsync(string query);
    Task<bool> CreateAnalyticsTablesAsync();
    Task<bool> ProcessEventBatchAsync(List<ProcessedEvent> events);
}

public class DuckDbService : IDuckDbService
{
    private readonly DuckDbOptions _options;
    private readonly ILogger<DuckDbService> _logger;
    private DuckDBConnection? _connection;
    private bool _isInitialized = false;

    public DuckDbService(IOptions<DuckDbOptions> options, ILogger<DuckDbService> logger)
    {
        _options = options.Value;
        _logger = logger;
    }

    public async Task InitializeAsync()
    {
        try
        {
            // Criar diretório se não existir
            var directory = Path.GetDirectoryName(_options.DatabasePath);
            if (!string.IsNullOrEmpty(directory) && !Directory.Exists(directory))
            {
                Directory.CreateDirectory(directory);
            }

            // Conectar ao DuckDB
            var connectionString = $"Data Source={_options.DatabasePath}";
            _connection = new DuckDBConnection(connectionString);
            await _connection.OpenAsync();

            // Criar tabelas se não existirem
            await CreateTablesAsync();
            await CreateAnalyticsTablesAsync();

            _isInitialized = true;
            _logger.LogInformation("DuckDB inicializado com sucesso. Database: {DatabasePath}", _options.DatabasePath);
        }
        catch (TypeInitializationException ex) when (ex.InnerException is DllNotFoundException)
        {
            _logger.LogWarning("DuckDB native library não encontrada. Analytics desabilitado.");
            _isInitialized = false;
            throw; // Re-throw para permitir fallback gracioso
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Erro ao inicializar DuckDB");
            throw;
        }
    }

    private async Task CreateTablesAsync()
    {
        if (_connection == null) return;

        var createTableSql = """
            CREATE TABLE IF NOT EXISTS processed_events (
                id VARCHAR PRIMARY KEY,
                event_type VARCHAR NOT NULL,
                topic VARCHAR NOT NULL,
                raw_data TEXT,
                processed_at TIMESTAMP NOT NULL,
                success BOOLEAN NOT NULL,
                error_message TEXT,
                enriched_data JSON
            );

            CREATE TABLE IF NOT EXISTS racing_analytics (
                id VARCHAR PRIMARY KEY,
                event_type VARCHAR NOT NULL,
                event_timestamp TIMESTAMP NOT NULL,
                pilot_id VARCHAR,
                motorcycle_id VARCHAR,
                race_id VARCHAR,
                participation_id VARCHAR,
                speed_kmh DOUBLE,
                position INTEGER,
                lap INTEGER,
                lap_time_ms BIGINT,
                location_lat DOUBLE,
                location_lng DOUBLE,
                processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );

            CREATE TABLE IF NOT EXISTS pilot_statistics (
                pilot_id VARCHAR PRIMARY KEY,
                pilot_name VARCHAR,
                category VARCHAR,
                total_races INTEGER DEFAULT 0,
                total_wins INTEGER DEFAULT 0,
                total_podiums INTEGER DEFAULT 0,
                best_lap_time_ms BIGINT,
                average_speed_kmh DOUBLE,
                total_distance_km DOUBLE,
                last_updated TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );

            CREATE TABLE IF NOT EXISTS race_statistics (
                race_id VARCHAR PRIMARY KEY,
                race_name VARCHAR,
                race_date TIMESTAMP,
                total_participants INTEGER DEFAULT 0,
                average_speed_kmh DOUBLE,
                fastest_lap_time_ms BIGINT,
                total_incidents INTEGER DEFAULT 0,
                weather_conditions VARCHAR,
                track_conditions VARCHAR,
                last_updated TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
        """;

        using var command = _connection.CreateCommand();
        command.CommandText = createTableSql;
        await command.ExecuteNonQueryAsync();

        _logger.LogInformation("Tabelas DuckDB criadas/verificadas com sucesso");
    }

    public async Task<bool> CreateAnalyticsTablesAsync()
    {
        if (_connection == null || !_isInitialized) return false;

        try
        {
            var analyticsSql = """
                -- Criar view materializada para estatísticas em tempo real
                CREATE OR REPLACE VIEW live_race_positions AS
                SELECT 
                    ra.race_id,
                    ra.pilot_id,
                    ra.position,
                    ra.lap,
                    ra.speed_kmh,
                    ra.event_timestamp,
                    ROW_NUMBER() OVER (PARTITION BY ra.race_id, ra.pilot_id ORDER BY ra.event_timestamp DESC) as rn
                FROM racing_analytics ra
                WHERE ra.event_type = 'EVENTO_TEMPO_REAL'
                    AND ra.position IS NOT NULL;

                -- Criar view para estatísticas de voltas
                CREATE OR REPLACE VIEW lap_statistics AS
                SELECT 
                    race_id,
                    pilot_id,
                    lap,
                    MIN(lap_time_ms) as best_lap_time_ms,
                    AVG(speed_kmh) as avg_speed_kmh,
                    MAX(speed_kmh) as max_speed_kmh,
                    COUNT(*) as events_count
                FROM racing_analytics
                WHERE lap_time_ms IS NOT NULL
                GROUP BY race_id, pilot_id, lap;

                -- Criar índices para performance
                CREATE INDEX IF NOT EXISTS idx_racing_analytics_timestamp ON racing_analytics(event_timestamp);
                CREATE INDEX IF NOT EXISTS idx_racing_analytics_race_pilot ON racing_analytics(race_id, pilot_id);
                CREATE INDEX IF NOT EXISTS idx_processed_events_type ON processed_events(event_type);
            """;

            using var command = _connection.CreateCommand();
            command.CommandText = analyticsSql;
            await command.ExecuteNonQueryAsync();

            _logger.LogInformation("Tabelas de analytics criadas com sucesso");
            return true;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Erro ao criar tabelas de analytics");
            return false;
        }
    }

    public async Task<bool> InsertEventAsync(ProcessedEvent processedEvent)
    {
        if (_connection == null || !_isInitialized) return false;

        try
        {
            using var command = _connection.CreateCommand();
            command.CommandText = """
                INSERT INTO processed_events 
                (id, event_type, topic, raw_data, processed_at, success, error_message, enriched_data)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """;

            command.Parameters.Add(new DuckDBParameter { Value = processedEvent.Id.ToString() });
            command.Parameters.Add(new DuckDBParameter { Value = processedEvent.EventType });
            command.Parameters.Add(new DuckDBParameter { Value = processedEvent.Topic });
            command.Parameters.Add(new DuckDBParameter { Value = processedEvent.RawData });
            command.Parameters.Add(new DuckDBParameter { Value = processedEvent.ProcessedAt });
            command.Parameters.Add(new DuckDBParameter { Value = processedEvent.Success });
            command.Parameters.Add(new DuckDBParameter { Value = processedEvent.ErrorMessage });
            command.Parameters.Add(new DuckDBParameter { 
                Value = processedEvent.EnrichedData != null ? JsonSerializer.Serialize(processedEvent.EnrichedData) : null 
            });

            await command.ExecuteNonQueryAsync();
            return true;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Erro ao inserir evento processado no DuckDB");
            return false;
        }
    }

    public async Task<bool> ProcessEventBatchAsync(List<ProcessedEvent> events)
    {
        if (_connection == null || !_isInitialized || !events.Any()) return false;

        try
        {
            using var transaction = _connection.BeginTransaction();
            
            foreach (var processedEvent in events)
            {
                await InsertEventAsync(processedEvent);
                
                // Se for um evento de tempo real, processar analytics
                if (processedEvent.EventType == "EVENTO_TEMPO_REAL" && processedEvent.EnrichedData != null)
                {
                    await ProcessRealTimeAnalyticsAsync(processedEvent.EnrichedData);
                }
            }

            transaction.Commit();
            _logger.LogInformation("Lote de {Count} eventos processados com sucesso", events.Count);
            return true;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Erro ao processar lote de eventos");
            return false;
        }
    }

    private async Task ProcessRealTimeAnalyticsAsync(Dictionary<string, object> enrichedData)
    {
        try
        {
            using var command = _connection!.CreateCommand();
            command.CommandText = """
                INSERT INTO racing_analytics 
                (id, event_type, event_timestamp, pilot_id, motorcycle_id, race_id, 
                 participation_id, speed_kmh, position, lap, lap_time_ms, location_lat, location_lng)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """;

            command.Parameters.Add(new DuckDBParameter { Value = Guid.NewGuid().ToString() });
            command.Parameters.Add(new DuckDBParameter { Value = "EVENTO_TEMPO_REAL" });
            command.Parameters.Add(new DuckDBParameter { Value = GetValue<DateTime?>(enrichedData, "timestamp_evento") });
            command.Parameters.Add(new DuckDBParameter { Value = GetValue<string>(enrichedData, "pilot_id") });
            command.Parameters.Add(new DuckDBParameter { Value = GetValue<string>(enrichedData, "motorcycle_id") });
            command.Parameters.Add(new DuckDBParameter { Value = GetValue<string>(enrichedData, "race_id") });
            command.Parameters.Add(new DuckDBParameter { Value = GetValue<string>(enrichedData, "participacao_id") });
            command.Parameters.Add(new DuckDBParameter { Value = GetValue<double?>(enrichedData, "velocidade_kmh") });
            command.Parameters.Add(new DuckDBParameter { Value = GetValue<int?>(enrichedData, "posicao_atual") });
            command.Parameters.Add(new DuckDBParameter { Value = GetValue<int?>(enrichedData, "volta_atual") });
            command.Parameters.Add(new DuckDBParameter { Value = GetValue<long?>(enrichedData, "tempo_volta_ms") });
            command.Parameters.Add(new DuckDBParameter { Value = GetValue<double?>(enrichedData, "latitude") });
            command.Parameters.Add(new DuckDBParameter { Value = GetValue<double?>(enrichedData, "longitude") });

            await command.ExecuteNonQueryAsync();
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Erro ao processar analytics em tempo real");
        }
    }

    private T? GetValue<T>(Dictionary<string, object> data, string key)
    {
        if (data.TryGetValue(key, out var value) && value != null)
        {
            try
            {
                if (value is JsonElement jsonElement)
                {
                    return JsonSerializer.Deserialize<T>(jsonElement.GetRawText());
                }
                return (T)Convert.ChangeType(value, typeof(T));
            }
            catch
            {
                return default(T);
            }
        }
        return default(T);
    }

    public async Task<List<Dictionary<string, object>>> ExecuteQueryAsync(string query)
    {
        if (_connection == null || !_isInitialized) return new List<Dictionary<string, object>>();

        try
        {
            using var command = _connection.CreateCommand();
            command.CommandText = query;

            using var reader = await command.ExecuteReaderAsync();
            var results = new List<Dictionary<string, object>>();

            while (await reader.ReadAsync())
            {
                var row = new Dictionary<string, object>();
                for (int i = 0; i < reader.FieldCount; i++)
                {
                    var columnName = reader.GetName(i);
                    var value = reader.IsDBNull(i) ? null : reader.GetValue(i);
                    row[columnName] = value!;
                }
                results.Add(row);
            }

            return results;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Erro ao executar query DuckDB: {Query}", query);
            return new List<Dictionary<string, object>>();
        }
    }

    public void Dispose()
    {
        _connection?.Close();
        _connection?.Dispose();
    }
}