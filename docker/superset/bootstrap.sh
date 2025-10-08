#!/bin/bash

# Bootstrap script para Apache Superset

set -e

echo "🚀 Iniciando configuração do Superset..."

# Aguardar o PostgreSQL ficar disponível
echo "⏳ Aguardando PostgreSQL..."
while ! nc -z postgres 5432; do
  sleep 1
done
echo "✅ PostgreSQL está disponível"

# Aguardar o Redis ficar disponível
echo "⏳ Aguardando Redis..."
while ! nc -z redis 6379; do
  sleep 1
done
echo "✅ Redis está disponível"

# Definir variáveis de ambiente
export SUPERSET_CONFIG_PATH=/app/superset_config.py
export FLASK_APP=superset

# Verificar se o banco já foi inicializado
if [ ! -f /app/superset_home/.initialized ]; then
    echo "🔧 Inicializando banco de dados do Superset..."
    superset db upgrade
    
    echo "👤 Criando usuário administrador..."
    superset fab create-admin \
        --username admin \
        --firstname Admin \
        --lastname User \
        --email admin@example.com \
        --password admin123
    
    echo "🎯 Inicializando Superset..."
    superset init
    
    echo "🏁 Importando dados de exemplo do sistema de corridas..."
    
    # Criar diretório de dados se não existir
    mkdir -p /app/data
    
    # Marcar como inicializado
    touch /app/superset_home/.initialized
    
    echo "✅ Superset inicializado com sucesso!"
else
    echo "ℹ️ Superset já foi inicializado anteriormente"
fi

echo "🚀 Iniciando servidor Superset..."
exec superset run -h 0.0.0.0 -p 8088 --with-threads --reload --debugger