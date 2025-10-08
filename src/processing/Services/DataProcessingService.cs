using Microsoft.Extensions.Logging;
using RacingProcessor.Models;
using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Threading.Tasks;
using System.Text.Json;

namespace RacingProcessor.Services;

public interface IDataProcessingService
{
    Task<ProcessedEvent> ProcessEventAsync(KafkaEvent kafkaEvent, string topic);
    Task<ProcessedEvent> EnrichEventDataAsync(ProcessedEvent processedEvent);
}

public class DataProcessingService : IDataProcessingService
{
    private readonly ILogger<DataProcessingService> _logger;
    private readonly IPostgreSqlService _postgreSqlService;

    public DataProcessingService(
        ILogger<DataProcessingService> logger,
        IPostgreSqlService postgreSqlService)
    {
        _logger = logger;
        _postgreSqlService = postgreSqlService;
    }

    public async Task<ProcessedEvent> ProcessEventAsync(KafkaEvent kafkaEvent, string topic)
    {
        var processedEvent = new ProcessedEvent
        {
            EventType = kafkaEvent.EventType,
            Topic = topic,
            RawData = JsonSerializer.Serialize(kafkaEvent),
            ProcessedAt = DateTime.UtcNow,
            Success = false
        };

        try
        {
            // Processar baseado no tipo de evento
            switch (kafkaEvent.EventType)
            {
                case "PILOTO_CRIADO":
                    processedEvent = await ProcessPilotEventAsync(kafkaEvent as PilotEvent, processedEvent);
                    break;
                
                case "MOTOCICLETA_CRIADA":
                    processedEvent = await ProcessMotorcycleEventAsync(kafkaEvent as MotorcycleEvent, processedEvent);
                    break;
                
                case "CORRIDA_CRIADA":
                    processedEvent = await ProcessRaceEventAsync(kafkaEvent as RacingEvent, processedEvent);
                    break;
                
                case "EVENTO_TEMPO_REAL":
                    processedEvent = await ProcessRealTimeEventAsync(kafkaEvent as RacingEvent, processedEvent);
                    break;
                
                default:
                    _logger.LogWarning("Tipo de evento não reconhecido: {EventType}", kafkaEvent.EventType);
                    processedEvent.ErrorMessage = $"Tipo de evento não reconhecido: {kafkaEvent.EventType}";
                    break;
            }

            // Enriquecer dados se o processamento foi bem-sucedido
            if (processedEvent.Success)
            {
                processedEvent = await EnrichEventDataAsync(processedEvent);
            }

            _logger.LogDebug("Evento processado: {EventType}, Sucesso: {Success}", 
                kafkaEvent.EventType, processedEvent.Success);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Erro ao processar evento: {EventType}", kafkaEvent.EventType);
            processedEvent.Success = false;
            processedEvent.ErrorMessage = ex.Message;
        }

        return processedEvent;
    }

    private async Task<ProcessedEvent> ProcessPilotEventAsync(PilotEvent? pilotEvent, ProcessedEvent processedEvent)
    {
        if (pilotEvent == null)
        {
            processedEvent.ErrorMessage = "Evento de piloto inválido";
            return processedEvent;
        }

        try
        {
            // Buscar dados adicionais do piloto
            var pilotData = await _postgreSqlService.GetPilotDataAsync(pilotEvent.PilotoId);
            
            if (pilotData != null)
            {
                processedEvent.EnrichedData = new Dictionary<string, object>
                {
                    ["pilot_id"] = pilotEvent.PilotoId,
                    ["pilot_name"] = $"{pilotEvent.Nome} {pilotEvent.Sobrenome}",
                    ["category"] = pilotEvent.Categoria,
                    ["event_timestamp"] = pilotEvent.Timestamp,
                    ["pilot_details"] = pilotData
                };
                
                processedEvent.Success = true;
                
                _logger.LogInformation("Evento de piloto processado: {PilotId} - {Name}", 
                    pilotEvent.PilotoId, $"{pilotEvent.Nome} {pilotEvent.Sobrenome}");
            }
            else
            {
                processedEvent.ErrorMessage = "Dados do piloto não encontrados no banco";
            }
        }
        catch (Exception ex)
        {
            processedEvent.ErrorMessage = $"Erro ao processar evento de piloto: {ex.Message}";
        }

        return processedEvent;
    }

    private async Task<ProcessedEvent> ProcessMotorcycleEventAsync(MotorcycleEvent? motorcycleEvent, ProcessedEvent processedEvent)
    {
        if (motorcycleEvent == null)
        {
            processedEvent.ErrorMessage = "Evento de motocicleta inválido";
            return processedEvent;
        }

        try
        {
            // Buscar dados adicionais da motocicleta
            var motorcycleData = await _postgreSqlService.GetMotorcycleDataAsync(motorcycleEvent.MotocicletaId);
            
            if (motorcycleData != null)
            {
                processedEvent.EnrichedData = new Dictionary<string, object>
                {
                    ["motorcycle_id"] = motorcycleEvent.MotocicletaId,
                    ["brand_model"] = $"{motorcycleEvent.Marca} {motorcycleEvent.Modelo}",
                    ["year"] = motorcycleEvent.Ano,
                    ["event_timestamp"] = motorcycleEvent.Timestamp,
                    ["motorcycle_details"] = motorcycleData
                };
                
                processedEvent.Success = true;
                
                _logger.LogInformation("Evento de motocicleta processado: {MotorcycleId} - {BrandModel}", 
                    motorcycleEvent.MotocicletaId, $"{motorcycleEvent.Marca} {motorcycleEvent.Modelo}");
            }
            else
            {
                processedEvent.ErrorMessage = "Dados da motocicleta não encontrados no banco";
            }
        }
        catch (Exception ex)
        {
            processedEvent.ErrorMessage = $"Erro ao processar evento de motocicleta: {ex.Message}";
        }

        return processedEvent;
    }

    private async Task<ProcessedEvent> ProcessRaceEventAsync(RacingEvent? racingEvent, ProcessedEvent processedEvent)
    {
        if (racingEvent == null)
        {
            processedEvent.ErrorMessage = "Evento de corrida inválido";
            return processedEvent;
        }

        try
        {
            Dictionary<string, object>? raceData = null;
            
            if (!string.IsNullOrEmpty(racingEvent.CorridaId))
            {
                raceData = await _postgreSqlService.GetRaceDataAsync(racingEvent.CorridaId);
            }

            processedEvent.EnrichedData = new Dictionary<string, object>
            {
                ["race_id"] = racingEvent.CorridaId ?? string.Empty,
                ["race_name"] = racingEvent.Nome ?? string.Empty,
                ["category"] = racingEvent.Categoria ?? string.Empty,
                ["event_timestamp"] = racingEvent.Timestamp,
                ["start_datetime"] = racingEvent.DataHoraInicio
            };

            if (raceData != null)
            {
                processedEvent.EnrichedData["race_details"] = raceData;
            }

            processedEvent.Success = true;
            
            _logger.LogInformation("Evento de corrida processado: {RaceId} - {Name}", 
                racingEvent.CorridaId, racingEvent.Nome);
        }
        catch (Exception ex)
        {
            processedEvent.ErrorMessage = $"Erro ao processar evento de corrida: {ex.Message}";
        }

        return processedEvent;
    }

    private async Task<ProcessedEvent> ProcessRealTimeEventAsync(RacingEvent? racingEvent, ProcessedEvent processedEvent)
    {
        if (racingEvent == null)
        {
            processedEvent.ErrorMessage = "Evento em tempo real inválido";
            return processedEvent;
        }

        try
        {
            // Inserir o evento em tempo real no PostgreSQL
            var inserted = await _postgreSqlService.InsertRealTimeEventAsync(racingEvent);
            
            if (inserted)
            {
                // Buscar dados da participação se disponível
                Dictionary<string, object>? participationData = null;
                if (!string.IsNullOrEmpty(racingEvent.ParticipacaoId))
                {
                    participationData = await _postgreSqlService.GetParticipationDataAsync(racingEvent.ParticipacaoId);
                }

                processedEvent.EnrichedData = new Dictionary<string, object>
                {
                    ["participacao_id"] = racingEvent.ParticipacaoId ?? string.Empty,
                    ["tipo_evento"] = racingEvent.TipoEvento ?? string.Empty,
                    ["timestamp_evento"] = racingEvent.TimestampEvento,
                    ["velocidade_kmh"] = racingEvent.VelocidadeKmh,
                    ["posicao_atual"] = racingEvent.PosicaoAtual,
                    ["volta_atual"] = racingEvent.VoltaAtual,
                    ["tempo_volta_ms"] = racingEvent.TempoVoltaMs,
                    ["latitude"] = racingEvent.Latitude,
                    ["longitude"] = racingEvent.Longitude,
                    ["rpm"] = racingEvent.Rpm,
                    ["temperatura_motor_celsius"] = racingEvent.TemperaturaMotorCelsius,
                    ["combustivel_percent"] = racingEvent.CombustivelPercent
                };

                if (participationData != null)
                {
                    processedEvent.EnrichedData["participation_details"] = participationData;
                    processedEvent.EnrichedData["pilot_id"] = participationData.GetValueOrDefault("piloto_id");
                    processedEvent.EnrichedData["motorcycle_id"] = participationData.GetValueOrDefault("motocicleta_id");
                    processedEvent.EnrichedData["race_id"] = participationData.GetValueOrDefault("corrida_id");
                }

                if (racingEvent.DadosAdicionais != null)
                {
                    processedEvent.EnrichedData["dados_adicionais"] = racingEvent.DadosAdicionais;
                }

                processedEvent.Success = true;
                
                _logger.LogDebug("Evento em tempo real processado: {ParticipationId} - {EventType}", 
                    racingEvent.ParticipacaoId, racingEvent.TipoEvento);
            }
            else
            {
                processedEvent.ErrorMessage = "Falha ao inserir evento em tempo real no banco";
            }
        }
        catch (Exception ex)
        {
            processedEvent.ErrorMessage = $"Erro ao processar evento em tempo real: {ex.Message}";
        }

        return processedEvent;
    }

    public async Task<ProcessedEvent> EnrichEventDataAsync(ProcessedEvent processedEvent)
    {
        try
        {
            if (processedEvent.EnrichedData == null)
            {
                processedEvent.EnrichedData = new Dictionary<string, object>();
            }

            // Adicionar informações de contexto
            processedEvent.EnrichedData["processing_timestamp"] = DateTime.UtcNow;
            processedEvent.EnrichedData["processor_version"] = "1.0.0";
            processedEvent.EnrichedData["processing_duration_ms"] = 
                (DateTime.UtcNow - processedEvent.ProcessedAt).TotalMilliseconds;

            // Adicionar métricas específicas baseadas no tipo de evento
            switch (processedEvent.EventType)
            {
                case "EVENTO_TEMPO_REAL":
                    await EnrichRealTimeEventAsync(processedEvent);
                    break;
                
                case "PILOTO_CRIADO":
                case "MOTOCICLETA_CRIADA":
                case "CORRIDA_CRIADA":
                    // Adicionar contadores ou métricas específicas se necessário
                    break;
            }

            _logger.LogDebug("Dados enriquecidos para evento: {EventType}", processedEvent.EventType);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Erro ao enriquecer dados do evento: {EventType}", processedEvent.EventType);
        }

        return processedEvent;
    }

    private async Task EnrichRealTimeEventAsync(ProcessedEvent processedEvent)
    {
        if (processedEvent.EnrichedData == null) return;

        try
        {
            // Calcular métricas adicionais para eventos em tempo real
            if (processedEvent.EnrichedData.TryGetValue("velocidade_kmh", out var velocidadeObj) 
                && velocidadeObj is double velocidade)
            {
                processedEvent.EnrichedData["velocidade_ms"] = velocidade / 3.6; // Converter para m/s
                
                // Classificar velocidade
                processedEvent.EnrichedData["velocidade_categoria"] = velocidade switch
                {
                    < 50 => "BAIXA",
                    < 100 => "MEDIA",
                    < 200 => "ALTA",
                    _ => "EXTREMA"
                };
            }

            // Adicionar informações de zona geográfica se coordenadas estão disponíveis
            if (processedEvent.EnrichedData.TryGetValue("latitude", out var latObj) 
                && processedEvent.EnrichedData.TryGetValue("longitude", out var lngObj)
                && latObj is double latitude && lngObj is double longitude)
            {
                processedEvent.EnrichedData["zona_geografica"] = DetermineGeographicZone(latitude, longitude);
            }

            await Task.CompletedTask; // Para manter a assinatura async
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Erro ao enriquecer evento em tempo real");
        }
    }

    private string DetermineGeographicZone(double latitude, double longitude)
    {
        // Lógica simples para determinar zona geográfica (pode ser expandida)
        if (latitude >= -35 && latitude <= 5 && longitude >= -75 && longitude <= -30)
        {
            return "BRASIL";
        }
        
        return "INTERNACIONAL";
    }
}