using System.Text.Json.Serialization;

using System;
using System.Collections.Generic;

namespace RacingProcessor.Models;

public class KafkaEvent
{
    [JsonPropertyName("event_type")]
    public string EventType { get; set; } = string.Empty;
    
    [JsonPropertyName("timestamp")]
    public DateTime Timestamp { get; set; }
    
    [JsonPropertyName("event_source")]
    public string EventSource { get; set; } = string.Empty;
}

public class PilotEvent : KafkaEvent
{
    [JsonPropertyName("piloto_id")]
    public string PilotoId { get; set; } = string.Empty;
    
    [JsonPropertyName("nome")]
    public string Nome { get; set; } = string.Empty;
    
    [JsonPropertyName("sobrenome")]
    public string Sobrenome { get; set; } = string.Empty;
    
    [JsonPropertyName("categoria")]
    public string Categoria { get; set; } = string.Empty;
}

public class MotorcycleEvent : KafkaEvent
{
    [JsonPropertyName("motocicleta_id")]
    public string MotocicletaId { get; set; } = string.Empty;
    
    [JsonPropertyName("marca")]
    public string Marca { get; set; } = string.Empty;
    
    [JsonPropertyName("modelo")]
    public string Modelo { get; set; } = string.Empty;
    
    [JsonPropertyName("ano")]
    public int Ano { get; set; }
}

public class RacingEvent : KafkaEvent
{
    [JsonPropertyName("corrida_id")]
    public string? CorridaId { get; set; }
    
    [JsonPropertyName("nome")]
    public string? Nome { get; set; }
    
    [JsonPropertyName("categoria")]
    public string? Categoria { get; set; }
    
    [JsonPropertyName("data_hora_inicio")]
    public DateTime? DataHoraInicio { get; set; }
    
    // Campos para eventos em tempo real
    [JsonPropertyName("participacao_id")]
    public string? ParticipacaoId { get; set; }
    
    [JsonPropertyName("tipo_evento")]
    public string? TipoEvento { get; set; }
    
    [JsonPropertyName("timestamp_evento")]
    public DateTime? TimestampEvento { get; set; }
    
    [JsonPropertyName("latitude")]
    public double? Latitude { get; set; }
    
    [JsonPropertyName("longitude")]
    public double? Longitude { get; set; }
    
    [JsonPropertyName("velocidade_kmh")]
    public double? VelocidadeKmh { get; set; }
    
    [JsonPropertyName("rpm")]
    public int? Rpm { get; set; }
    
    [JsonPropertyName("temperatura_motor_celsius")]
    public int? TemperaturaMotorCelsius { get; set; }
    
    [JsonPropertyName("combustivel_percent")]
    public double? CombustivelPercent { get; set; }
    
    [JsonPropertyName("posicao_atual")]
    public int? PosicaoAtual { get; set; }
    
    [JsonPropertyName("volta_atual")]
    public int? VoltaAtual { get; set; }
    
    [JsonPropertyName("tempo_volta_ms")]
    public long? TempoVoltaMs { get; set; }
    
    [JsonPropertyName("dados_adicionais")]
    public Dictionary<string, object>? DadosAdicionais { get; set; }
}

public class ProcessedEvent
{
    public Guid Id { get; set; } = Guid.NewGuid();
    public string EventType { get; set; } = string.Empty;
    public string Topic { get; set; } = string.Empty;
    public string RawData { get; set; } = string.Empty;
    public DateTime ProcessedAt { get; set; } = DateTime.UtcNow;
    public bool Success { get; set; }
    public string? ErrorMessage { get; set; }
    public Dictionary<string, object>? EnrichedData { get; set; }
}