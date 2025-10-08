# Racing Processor - Serviço de Processamento C#

## Visão Geral

O Racing Processor é um serviço C# (.NET 8.0) responsável pelo processamento em tempo real de eventos de corrida. Este serviço consome mensagens do Apache Kafka, processa os dados e armazena análises no DuckDB para posterior visualização no Apache Superset.

## Arquitetura

```
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│   Apache Kafka  │ -> │ Racing Processor│ -> │     DuckDB      │
│   (Eventos)     │    │    (C# .NET)    │    │   (Analytics)   │
└─────────────────┘    └─────────────────┘    └─────────────────┘
                                │
                                ▼
                        ┌─────────────────┐
                        │   PostgreSQL    │
                        │  (Enriquecimento)│
                        └─────────────────┘
```

## Funcionalidades

### Processamento de Eventos
- **Consumo Kafka**: Conecta aos tópicos `racing-events`, `pilot-events`, `motorcycle-events`
- **Processamento em Lote**: Agrupa eventos para processamento eficiente
- **Enriquecimento de Dados**: Adiciona contexto aos eventos usando dados do PostgreSQL
- **Analytics**: Calcula métricas em tempo real usando DuckDB

### Tipos de Eventos Processados

1. **Eventos de Piloto**
   - Criação/atualização de pilotos
   - Estatísticas de desempenho
   - Classificações

2. **Eventos de Motocicleta**
   - Dados técnicos das motos
   - Telemetria de performance
   - Manutenção

3. **Eventos de Corrida**
   - Posições em tempo real
   - Tempos de volta
   - Eventos da pista

## Configuração

### appsettings.json

```json
{
  "Kafka": {
    "BootstrapServers": "localhost:9092",
    "GroupId": "racing-processor",
    "ConsumerTopics": "racing-events,pilot-events,motorcycle-events",
    "MaxPollRecords": 100,
    "SessionTimeoutMs": 30000,
    "AutoOffsetReset": "earliest"
  },
  "Database": {
    "ConnectionString": "Host=localhost;Port=5432;Database=racing_db;Username=admin;Password=admin123",
    "CommandTimeout": 30,
    "MaxRetryAttempts": 3,
    "RetryDelayMs": 1000
  },
  "DuckDB": {
    "DatabasePath": "./data/analytics.duckdb",
    "MaxConnections": 10,
    "CreateIfNotExists": true,
    "TempDirectory": "./temp",
    "MemoryLimitMB": 1024
  },
  "Logging": {
    "LogLevel": {
      "Default": "Information",
      "Microsoft": "Warning",
      "System": "Warning"
    }
  }
}
```

## Execução

### Desenvolvimento Local

```bash
# Instalar dependências
dotnet restore

# Executar aplicação
dotnet run

# Executar com hot reload
dotnet watch run
```

### Docker

```bash
# Build da imagem
docker build -t racing-processor .

# Executar container
docker run -d \
  --name racing-processor \
  -e Database__ConnectionString="Host=postgres;Database=racing_db;Username=admin;Password=admin123" \
  -e Kafka__BootstrapServers="kafka:9092" \
  -v $(pwd)/data:/app/data \
  racing-processor
```

### Docker Compose

```bash
# Executar todo o sistema
docker-compose up -d racing-processor
```

## Monitoramento

### Logs
O serviço produz logs estruturados com informações sobre:
- Eventos processados
- Métricas de performance
- Erros e exceções
- Conectividade com serviços

### Health Check
- Endpoint: `http://localhost:8080/health`
- Verifica conectividade com Kafka, PostgreSQL e DuckDB

### Métricas
- Taxa de processamento de eventos
- Tempo médio de processamento
- Erros por tipo de evento
- Status das conexões

## Estrutura do Projeto

```
src/processing/
├── Config/                    # Configurações
│   ├── KafkaConfig.cs
│   ├── DatabaseConfig.cs
│   └── DuckDbConfig.cs
├── Models/                    # Modelos de dados
│   ├── KafkaEvent.cs
│   ├── ProcessedEvent.cs
│   ├── PilotEvent.cs
│   ├── MotorcycleEvent.cs
│   └── RacingEvent.cs
├── Services/                  # Serviços
│   ├── IKafkaConsumerService.cs
│   ├── KafkaConsumerService.cs
│   ├── IDataProcessingService.cs
│   ├── DataProcessingService.cs
│   ├── IDuckDbService.cs
│   ├── DuckDbService.cs
│   ├── PostgreSqlService.cs
│   └── IPostgreSqlService.cs
├── RacingProcessorWorker.cs   # Worker principal
├── Program.cs                 # Ponto de entrada
├── Dockerfile                 # Container Docker
└── RacingProcessor.csproj     # Projeto .NET
```

## Dependências Principais

- **Microsoft.Extensions.Hosting** - Framework de host
- **Confluent.Kafka** - Cliente Kafka
- **Npgsql** - Driver PostgreSQL
- **DuckDB.NET.Data** - Driver DuckDB
- **Microsoft.Extensions.Logging** - Sistema de logs
- **System.Text.Json** - Serialização JSON

## Desenvolvimento

### Adicionando Novos Tipos de Evento

1. Criar modelo na pasta `Models/`
2. Implementar processamento em `DataProcessingService`
3. Adicionar consultas DuckDB em `DuckDbService`
4. Configurar consumo do tópico Kafka

### Debugging

```bash
# Logs detalhados
export ASPNETCORE_ENVIRONMENT=Development
dotnet run

# Verificar tópicos Kafka
docker exec -it kafka kafka-topics --list --bootstrap-server localhost:9092

# Monitorar mensagens
docker exec -it kafka kafka-console-consumer --topic racing-events --bootstrap-server localhost:9092

# Verificar DuckDB
docker exec -it racing-processor duckdb /app/data/analytics.duckdb
```

## Performance

### Otimizações Implementadas
- Processamento em lote de eventos
- Pool de conexões com DuckDB
- Cache de consultas PostgreSQL
- Processamento assíncrono

### Limites Recomendados
- **Batch Size**: 100 eventos
- **Memory Limit**: 1GB para DuckDB
- **Max Connections**: 10 para DuckDB
- **Poll Interval**: 30 segundos

## Troubleshooting

### Problemas Comuns

1. **Erro de conexão Kafka**
   - Verificar se o Kafka está rodando
   - Confirmar configuração `BootstrapServers`
   - Verificar network do Docker

2. **Falha no PostgreSQL**
   - Verificar credenciais de conexão
   - Confirmar se o banco `racing_db` existe
   - Verificar logs do PostgreSQL

3. **Erro no DuckDB**
   - Verificar permissões da pasta `/app/data`
   - Confirmar espaço em disco disponível
   - Verificar limite de memória

4. **Performance Degradada**
   - Aumentar `MaxConnections` do DuckDB
   - Ajustar `BatchSize` baseado na carga
   - Verificar uso de memória
   - Analisar logs de performance

## Contribuição

Para contribuir com o projeto:

1. Fazer fork do repositório
2. Criar branch para feature/bugfix
3. Implementar mudanças com testes
4. Atualizar documentação
5. Submeter pull request

## Licença

Este projeto é parte do sistema de gerenciamento de corridas e está licenciado sob MIT License.