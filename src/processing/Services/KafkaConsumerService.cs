using Confluent.Kafka;
using Microsoft.Extensions.Options;
using Microsoft.Extensions.Logging;
using RacingProcessor.Models;
using RacingProcessor.Config;
using System;
using System.Threading;
using System.Threading.Tasks;
using System.Text.Json;

namespace RacingProcessor.Services;

public interface IKafkaConsumerService
{
    Task StartConsumingAsync(CancellationToken cancellationToken);
    event EventHandler<KafkaEvent> OnEventReceived;
}

public class KafkaConsumerService : IKafkaConsumerService
{
    private readonly KafkaOptions _kafkaOptions;
    private readonly ILogger<KafkaConsumerService> _logger;
    private IConsumer<Ignore, string>? _consumer;

    public event EventHandler<KafkaEvent>? OnEventReceived;

    public KafkaConsumerService(IOptions<KafkaOptions> kafkaOptions, ILogger<KafkaConsumerService> logger)
    {
        _kafkaOptions = kafkaOptions.Value;
        _logger = logger;
    }

    public async Task StartConsumingAsync(CancellationToken cancellationToken)
    {
        var config = new ConsumerConfig
        {
            BootstrapServers = _kafkaOptions.BootstrapServers,
            GroupId = _kafkaOptions.GroupId,
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = _kafkaOptions.EnableAutoCommit,
            StatisticsIntervalMs = 5000,
            SessionTimeoutMs = 6000,
            AutoCommitIntervalMs = _kafkaOptions.CommitIntervalMs
        };

        _consumer = new ConsumerBuilder<Ignore, string>(config)
            .SetErrorHandler((_, e) => _logger.LogError("Erro no consumidor Kafka: {Error}", e.Reason))
            .SetStatisticsHandler((_, json) => _logger.LogDebug("Estatísticas Kafka: {Stats}", json))
            .Build();

        try
        {
            _consumer.Subscribe(_kafkaOptions.Topics);
            _logger.LogInformation("Consumidor Kafka iniciado. Tópicos: {Topics}", string.Join(", ", _kafkaOptions.Topics));

            await Task.Run(() =>
            {
                while (!cancellationToken.IsCancellationRequested)
                {
                    try
                    {
                        var consumeResult = _consumer.Consume(cancellationToken);
                        
                        if (consumeResult?.Message?.Value != null)
                        {
                            ProcessMessage(consumeResult);
                        }
                    }
                    catch (ConsumeException ex)
                    {
                        _logger.LogError(ex, "Erro ao consumir mensagem");
                    }
                    catch (OperationCanceledException)
                    {
                        _logger.LogInformation("Consumo cancelado");
                        break;
                    }
                    catch (Exception ex)
                    {
                        _logger.LogError(ex, "Erro inesperado no consumidor");
                    }
                }
            }, cancellationToken);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Erro ao iniciar consumidor Kafka");
            throw;
        }
        finally
        {
            _consumer?.Close();
            _consumer?.Dispose();
        }
    }

    private void ProcessMessage(ConsumeResult<Ignore, string> consumeResult)
    {
        try
        {
            var topic = consumeResult.Topic;
            var messageValue = consumeResult.Message.Value;

            _logger.LogDebug("Mensagem recebida do tópico {Topic}: {Message}", topic, messageValue);

            KafkaEvent? kafkaEvent = topic switch
            {
                "pilot-events" => JsonSerializer.Deserialize<PilotEvent>(messageValue),
                "motorcycle-events" => JsonSerializer.Deserialize<MotorcycleEvent>(messageValue),
                "racing-events" => JsonSerializer.Deserialize<RacingEvent>(messageValue),
                _ => JsonSerializer.Deserialize<KafkaEvent>(messageValue)
            };

            if (kafkaEvent != null)
            {
                OnEventReceived?.Invoke(this, kafkaEvent);
                _logger.LogDebug("Evento processado: {EventType} do tópico {Topic}", kafkaEvent.EventType, topic);
            }
            else
            {
                _logger.LogWarning("Não foi possível deserializar mensagem do tópico {Topic}", topic);
            }
        }
        catch (JsonException ex)
        {
            _logger.LogError(ex, "Erro ao deserializar mensagem JSON do tópico {Topic}", consumeResult.Topic);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Erro ao processar mensagem do tópico {Topic}", consumeResult.Topic);
        }
    }
}