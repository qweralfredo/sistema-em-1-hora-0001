using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using RacingProcessor.Services;
using RacingProcessor.Models;
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

namespace RacingProcessor;

public class RacingProcessorWorker : BackgroundService
{
    private readonly ILogger<RacingProcessorWorker> _logger;
    private readonly IKafkaConsumerService _kafkaConsumerService;
    private readonly IDataProcessingService _dataProcessingService;
    private readonly IDuckDbService _duckDbService;
    
    private readonly ConcurrentQueue<ProcessedEvent> _eventQueue = new();
    private readonly Timer _batchProcessor;
    private readonly int _batchSize = 100;
    private readonly TimeSpan _batchInterval = TimeSpan.FromSeconds(30);

    public RacingProcessorWorker(
        ILogger<RacingProcessorWorker> logger,
        IKafkaConsumerService kafkaConsumerService,
        IDataProcessingService dataProcessingService,
        IDuckDbService duckDbService)
    {
        _logger = logger;
        _kafkaConsumerService = kafkaConsumerService;
        _dataProcessingService = dataProcessingService;
        _duckDbService = duckDbService;
        
        // Configurar processamento em lote
        _batchProcessor = new Timer(ProcessEventBatchCallback, null, (int)_batchInterval.TotalMilliseconds, (int)_batchInterval.TotalMilliseconds);
        
        // Inscrever-se aos eventos do Kafka
        _kafkaConsumerService.OnEventReceived += OnKafkaEventReceived;
    }

    private void ProcessEventBatchCallback(object? state)
    {
        _ = ProcessEventBatch(state);
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        try
        {
            _logger.LogInformation("Iniciando Racing Processor Worker...");
            
            // Tentar inicializar DuckDB
            try
            {
                await _duckDbService.InitializeAsync();
                _logger.LogInformation("DuckDB inicializado com sucesso");
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Falha ao inicializar DuckDB - continuando sem analytics");
            }
            
            // Iniciar consumo do Kafka
            await _kafkaConsumerService.StartConsumingAsync(stoppingToken);
        }
        catch (OperationCanceledException)
        {
            _logger.LogInformation("Racing Processor Worker foi cancelado");
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Erro durante execução do Racing Processor Worker");
            throw;
        }
    }

    private async void OnKafkaEventReceived(object? sender, KafkaEvent kafkaEvent)
    {
        try
        {
            var topic = DetermineTopicFromEvent(kafkaEvent);
            
            _logger.LogDebug("Processando evento: {EventType} do tópico {Topic}", 
                kafkaEvent.EventType, topic);
            
            // Processar evento
            var processedEvent = await _dataProcessingService.ProcessEventAsync(kafkaEvent, topic);
            
            // Adicionar à fila para processamento em lote
            _eventQueue.Enqueue(processedEvent);
            
            // Se a fila está ficando cheia, processar imediatamente
            if (_eventQueue.Count >= _batchSize)
            {
                await ProcessEventBatch(null);
            }
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Erro ao processar evento Kafka: {EventType}", kafkaEvent.EventType);
        }
    }

    private async Task ProcessEventBatch(object? state)
    {
        if (_eventQueue.IsEmpty) return;

        var events = new List<ProcessedEvent>();
        
        // Drenar a fila até o tamanho do lote
        while (events.Count < _batchSize && _eventQueue.TryDequeue(out var processedEvent))
        {
            events.Add(processedEvent);
        }

        if (!events.Any()) return;

        try
        {
            _logger.LogInformation("Processando lote de {Count} eventos...", events.Count);
            
            // Processar eventos em lote no DuckDB
            var success = await _duckDbService.ProcessEventBatchAsync(events);
            
            if (success)
            {
                var successCount = events.Count(e => e.Success);
                var errorCount = events.Count(e => !e.Success);
                
                _logger.LogInformation(
                    "Lote processado com sucesso. Sucessos: {SuccessCount}, Erros: {ErrorCount}", 
                    successCount, errorCount);
                
                // Log de métricas
                LogProcessingMetrics(events);
            }
            else
            {
                _logger.LogError("Falha ao processar lote de eventos no DuckDB");
                
                // Recolocar eventos na fila para tentar novamente (com limite)
                foreach (var evt in events.Where(e => e.Success))
                {
                    _eventQueue.Enqueue(evt);
                }
            }
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Erro durante processamento do lote");
            
            // Recolocar eventos na fila
            foreach (var evt in events)
            {
                _eventQueue.Enqueue(evt);
            }
        }
    }

    private void LogProcessingMetrics(List<ProcessedEvent> events)
    {
        try
        {
            var eventsByType = events.GroupBy(e => e.EventType)
                .ToDictionary(g => g.Key, g => new { Count = g.Count(), Success = g.Count(e => e.Success) });

            foreach (var eventType in eventsByType)
            {
                _logger.LogInformation(
                    "Métricas - Tipo: {EventType}, Total: {Total}, Sucessos: {Success}, Taxa: {Rate:P2}",
                    eventType.Key, 
                    eventType.Value.Count, 
                    eventType.Value.Success,
                    (double)eventType.Value.Success / eventType.Value.Count);
            }

            // Calcular tempo médio de processamento
            var processingTimes = events
                .Where(e => e.EnrichedData?.ContainsKey("processing_duration_ms") == true)
                .Select(e => Convert.ToDouble(e.EnrichedData!["processing_duration_ms"]))
                .ToList();

            if (processingTimes.Any())
            {
                _logger.LogInformation(
                    "Tempo médio de processamento: {AvgTime:F2}ms, Máximo: {MaxTime:F2}ms",
                    processingTimes.Average(),
                    processingTimes.Max());
            }
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Erro ao calcular métricas de processamento");
        }
    }

    private string DetermineTopicFromEvent(KafkaEvent kafkaEvent)
    {
        return kafkaEvent switch
        {
            PilotEvent => "pilot-events",
            MotorcycleEvent => "motorcycle-events",
            RacingEvent => "racing-events",
            _ => "unknown"
        };
    }

    public override async Task StopAsync(CancellationToken cancellationToken)
    {
        _logger.LogInformation("Parando Racing Processor Worker...");
        
        try
        {
            // Parar o timer de processamento em lote
            _batchProcessor.Dispose();
            
            // Processar eventos restantes na fila
            if (!_eventQueue.IsEmpty)
            {
                _logger.LogInformation("Processando {Count} eventos restantes...", _eventQueue.Count);
                await ProcessEventBatch(null);
            }
            
            await base.StopAsync(cancellationToken);
            
            _logger.LogInformation("Racing Processor Worker parado com sucesso");
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Erro ao parar Racing Processor Worker");
        }
    }

    public override void Dispose()
    {
        try
        {
            _batchProcessor?.Dispose();
            base.Dispose();
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Erro durante dispose do Racing Processor Worker");
        }
    }
}