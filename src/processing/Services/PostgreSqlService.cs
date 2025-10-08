using Npgsql;
using Microsoft.Extensions.Options;
using Microsoft.Extensions.Logging;
using RacingProcessor.Models;
using RacingProcessor.Config;
using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using System.Text.Json;

namespace RacingProcessor.Services;

public interface IPostgreSqlService
{
    Task<bool> TestConnectionAsync();
    Task<bool> UpdateEventAsProcessedAsync(string eventId);
    Task<Dictionary<string, object>?> GetPilotDataAsync(string pilotId);
    Task<Dictionary<string, object>?> GetMotorcycleDataAsync(string motorcycleId);
    Task<Dictionary<string, object>?> GetRaceDataAsync(string raceId);
    Task<Dictionary<string, object>?> GetParticipationDataAsync(string participationId);
    Task<bool> InsertRealTimeEventAsync(RacingEvent racingEvent);
}

public class PostgreSqlService : IPostgreSqlService
{
    private readonly DatabaseConfig _options;
    private readonly ILogger<PostgreSqlService> _logger;
    private NpgsqlConnection? _connection;

    public PostgreSqlService(IOptions<DatabaseConfig> options, ILogger<PostgreSqlService> logger)
    {
        _options = options.Value;
        _logger = logger;
    }

    public async Task<bool> TestConnectionAsync()
    {
        try
        {
            using var connection = new NpgsqlConnection(_options.ConnectionString);
            await connection.OpenAsync();
            
            using var command = connection.CreateCommand();
            command.CommandText = "SELECT 1";
            var result = await command.ExecuteScalarAsync();
            
            return result != null && result.Equals(1);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Erro ao testar conexão com PostgreSQL");
            return false;
        }
    }

    private async Task<NpgsqlConnection> GetConnectionAsync()
    {
        if (_connection == null || _connection.State != System.Data.ConnectionState.Open)
        {
            _connection = new NpgsqlConnection(_options.ConnectionString);
            await _connection.OpenAsync();
        }
        return _connection;
    }

    public async Task<bool> UpdateEventAsProcessedAsync(string eventId)
    {
        try
        {
            var connection = await GetConnectionAsync();
            using var command = new NpgsqlCommand(
                "UPDATE eventos_tempo_real SET processado = true WHERE id = @id", 
                connection);
            
            command.Parameters.AddWithValue("id", eventId);
            var rowsAffected = await command.ExecuteNonQueryAsync();
            
            return rowsAffected > 0;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Erro ao atualizar evento como processado: {EventId}", eventId);
            return false;
        }
    }

    public async Task<Dictionary<string, object>?> GetPilotDataAsync(string pilotId)
    {
        try
        {
            var connection = await GetConnectionAsync();
            using var command = new NpgsqlCommand("""
                SELECT id, nome, sobrenome, categoria, nacionalidade, experiencia_anos
                FROM pilotos 
                WHERE id = @id
            """, connection);
            
            command.Parameters.AddWithValue("id", pilotId);
            
            using var reader = await command.ExecuteReaderAsync();
            if (await reader.ReadAsync())
            {
                var data = new Dictionary<string, object>();
                for (int i = 0; i < reader.FieldCount; i++)
                {
                    var columnName = reader.GetName(i);
                    var value = reader.IsDBNull(i) ? null : reader.GetValue(i);
                    data[columnName] = value!;
                }
                return data;
            }
            
            return null;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Erro ao buscar dados do piloto: {PilotId}", pilotId);
            return null;
        }
    }

    public async Task<Dictionary<string, object>?> GetMotorcycleDataAsync(string motorcycleId)
    {
        try
        {
            var connection = await GetConnectionAsync();
            using var command = new NpgsqlCommand("""
                SELECT id, marca, modelo, ano, cilindrada, tipo, potencia_hp
                FROM motocicletas 
                WHERE id = @id
            """, connection);
            
            command.Parameters.AddWithValue("id", motorcycleId);
            
            using var reader = await command.ExecuteReaderAsync();
            if (await reader.ReadAsync())
            {
                var data = new Dictionary<string, object>();
                for (int i = 0; i < reader.FieldCount; i++)
                {
                    var columnName = reader.GetName(i);
                    var value = reader.IsDBNull(i) ? null : reader.GetValue(i);
                    data[columnName] = value!;
                }
                return data;
            }
            
            return null;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Erro ao buscar dados da motocicleta: {MotorcycleId}", motorcycleId);
            return null;
        }
    }

    public async Task<Dictionary<string, object>?> GetRaceDataAsync(string raceId)
    {
        try
        {
            var connection = await GetConnectionAsync();
            using var command = new NpgsqlCommand("""
                SELECT c.id, c.nome, c.categoria, c.data_hora_inicio, c.numero_voltas,
                       p.nome as percurso_nome, p.distancia_km
                FROM corridas c
                JOIN percursos p ON c.percurso_id = p.id
                WHERE c.id = @id
            """, connection);
            
            command.Parameters.AddWithValue("id", raceId);
            
            using var reader = await command.ExecuteReaderAsync();
            if (await reader.ReadAsync())
            {
                var data = new Dictionary<string, object>();
                for (int i = 0; i < reader.FieldCount; i++)
                {
                    var columnName = reader.GetName(i);
                    var value = reader.IsDBNull(i) ? null : reader.GetValue(i);
                    data[columnName] = value!;
                }
                return data;
            }
            
            return null;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Erro ao buscar dados da corrida: {RaceId}", raceId);
            return null;
        }
    }

    public async Task<Dictionary<string, object>?> GetParticipationDataAsync(string participationId)
    {
        try
        {
            var connection = await GetConnectionAsync();
            using var command = new NpgsqlCommand("""
                SELECT par.id, par.corrida_id, par.piloto_id, par.motocicleta_id, 
                       par.numero_participacao, par.status_participacao,
                       p.nome as piloto_nome, m.marca as moto_marca, m.modelo as moto_modelo
                FROM participacoes par
                JOIN pilotos p ON par.piloto_id = p.id
                JOIN motocicletas m ON par.motocicleta_id = m.id
                WHERE par.id = @id
            """, connection);
            
            command.Parameters.AddWithValue("id", participationId);
            
            using var reader = await command.ExecuteReaderAsync();
            if (await reader.ReadAsync())
            {
                var data = new Dictionary<string, object>();
                for (int i = 0; i < reader.FieldCount; i++)
                {
                    var columnName = reader.GetName(i);
                    var value = reader.IsDBNull(i) ? null : reader.GetValue(i);
                    data[columnName] = value!;
                }
                return data;
            }
            
            return null;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Erro ao buscar dados da participação: {ParticipationId}", participationId);
            return null;
        }
    }

    public async Task<bool> InsertRealTimeEventAsync(RacingEvent racingEvent)
    {
        try
        {
            var connection = await GetConnectionAsync();
            using var command = new NpgsqlCommand("""
                INSERT INTO eventos_tempo_real 
                (id, participacao_id, tipo_evento, timestamp_evento, latitude, longitude, 
                 velocidade_kmh, rpm, temperatura_motor_celsius, combustivel_percent, 
                 posicao_atual, volta_atual, tempo_volta_ms, dados_adicionais, processado)
                VALUES (@id, @participacao_id, @tipo_evento, @timestamp_evento, @latitude, @longitude,
                        @velocidade_kmh, @rpm, @temperatura_motor_celsius, @combustivel_percent,
                        @posicao_atual, @volta_atual, @tempo_volta_ms, @dados_adicionais, @processado)
            """, connection);
            
            command.Parameters.AddWithValue("id", Guid.NewGuid());
            command.Parameters.AddWithValue("participacao_id", racingEvent.ParticipacaoId ?? (object)DBNull.Value);
            command.Parameters.AddWithValue("tipo_evento", racingEvent.TipoEvento ?? (object)DBNull.Value);
            command.Parameters.AddWithValue("timestamp_evento", racingEvent.TimestampEvento.HasValue ? racingEvent.TimestampEvento.Value : DBNull.Value);
            command.Parameters.AddWithValue("latitude", racingEvent.Latitude ?? (object)DBNull.Value);
            command.Parameters.AddWithValue("longitude", racingEvent.Longitude ?? (object)DBNull.Value);
            command.Parameters.AddWithValue("velocidade_kmh", racingEvent.VelocidadeKmh ?? (object)DBNull.Value);
            command.Parameters.AddWithValue("rpm", racingEvent.Rpm ?? (object)DBNull.Value);
            command.Parameters.AddWithValue("temperatura_motor_celsius", racingEvent.TemperaturaMotorCelsius ?? (object)DBNull.Value);
            command.Parameters.AddWithValue("combustivel_percent", racingEvent.CombustivelPercent ?? (object)DBNull.Value);
            command.Parameters.AddWithValue("posicao_atual", racingEvent.PosicaoAtual ?? (object)DBNull.Value);
            command.Parameters.AddWithValue("volta_atual", racingEvent.VoltaAtual ?? (object)DBNull.Value);
            command.Parameters.AddWithValue("tempo_volta_ms", racingEvent.TempoVoltaMs ?? (object)DBNull.Value);
            command.Parameters.AddWithValue("dados_adicionais", 
                racingEvent.DadosAdicionais is not null ? JsonSerializer.Serialize(racingEvent.DadosAdicionais) : DBNull.Value);
            command.Parameters.AddWithValue("processado", true);
            
            var rowsAffected = await command.ExecuteNonQueryAsync();
            return rowsAffected > 0;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Erro ao inserir evento em tempo real");
            return false;
        }
    }

    public void Dispose()
    {
        _connection?.Close();
        _connection?.Dispose();
    }
}