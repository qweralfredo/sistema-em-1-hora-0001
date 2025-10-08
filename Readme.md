
# Sistema de Processamento em 1 Hora

## Objetivo
Criar um sistema completo de processamento de dados para gerenciamento de corridas de motocicletas.

## Tecnologias Utilizadas
- **Python** - Camada de ingestão de dados
- **Kafka** - Message bus (sem schema registry)
- **PostgreSQL** - Banco de dados principal
- **C#** - Processamento de dados
- **S3 (MinIO)** - Armazenamento de objetos
- **DuckDB + Apache Superset** - BI embarcado

## Arquitetura do Sistema

### Componentes Principais
1. **Aplicação Web** (Bootstrap 3 + AdminLTE)
2. **Camada de Ingestão** (Python + Faker)
3. **Message Bus** (Kafka)
4. **Processamento** (C#)
5. **BI** (DuckDB + Superset)

## Funcionalidades

### Cadastros
- **Pilotos** - Gestão de pilotos
- **Motocicletas** - Gestão de veículos
- **Corridas** - Controle de eventos
- **Percursos** - Rotas das corridas

### Telas da Aplicação Web
- Listagem de registros
- Cadastro de dados
- Controle de entregas

## Scripts de Ingestão

### Dados Simulados
- Cadastro automático de pilotos e motocicletas
- Simulação de corridas com rotas fictícias
- Publicação automática no Kafka após persistência

### Processamento em Tempo Real
- Ingestão via Kafka
- Enriquecimento de dados com DuckDB

## Deployment Docker

### Serviços
- **Kafka 4.0**
- **MinIO** (S3 compatível)
- **PostgreSQL**
- **Apache Superset**

## Funcionalidade Bônus

### Página de Importação
- Interface web para importação em massa
- **DuckDB-WASM** para processamento no frontend
- Importação de 5 milhões de registros
- Integração com PostgreSQL via camada de serviço
