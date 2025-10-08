-- Criação do banco de dados para o Sistema de Corridas de Motocicletas
-- PostgreSQL Database Schema

-- Extensões necessárias
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

-- Tabela de Pilotos
CREATE TABLE IF NOT EXISTS pilotos (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    nome VARCHAR(255) NOT NULL,
    sobrenome VARCHAR(255) NOT NULL,
    data_nascimento DATE NOT NULL,
    nacionalidade VARCHAR(100) NOT NULL,
    numero_licenca VARCHAR(50) UNIQUE NOT NULL,
    categoria VARCHAR(50) NOT NULL, -- Rookie, Intermediário, Profissional, Elite
    experiencia_anos INTEGER DEFAULT 0,
    telefone VARCHAR(20),
    email VARCHAR(255) UNIQUE,
    endereco TEXT,
    status VARCHAR(20) DEFAULT 'ATIVO', -- ATIVO, INATIVO, SUSPENSO
    foto_url VARCHAR(500),
    observacoes TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Tabela de Motocicletas
CREATE TABLE IF NOT EXISTS motocicletas (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    marca VARCHAR(100) NOT NULL,
    modelo VARCHAR(100) NOT NULL,
    ano INTEGER NOT NULL,
    cilindrada INTEGER NOT NULL, -- em cc
    tipo VARCHAR(50) NOT NULL, -- Sport, Naked, Adventure, etc.
    numero_chassi VARCHAR(100) UNIQUE NOT NULL,
    placa VARCHAR(20) UNIQUE NOT NULL,
    cor VARCHAR(50),
    peso_kg DECIMAL(6,2),
    potencia_hp INTEGER,
    velocidade_maxima_kmh INTEGER,
    combustivel VARCHAR(30) DEFAULT 'Gasolina',
    status VARCHAR(20) DEFAULT 'DISPONIVEL', -- DISPONIVEL, EM_USO, MANUTENCAO, INDISPONIVEL
    proprietario_id UUID REFERENCES pilotos(id),
    observacoes TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Tabela de Percursos
CREATE TABLE IF NOT EXISTS percursos (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    nome VARCHAR(255) NOT NULL,
    descricao TEXT,
    distancia_km DECIMAL(8,2) NOT NULL,
    dificuldade VARCHAR(20) NOT NULL, -- FACIL, MEDIO, DIFICIL, EXTREMO
    tipo_terreno VARCHAR(50) NOT NULL, -- Asfalto, Terra, Misto
    local VARCHAR(255) NOT NULL,
    cidade VARCHAR(100) NOT NULL,
    estado VARCHAR(50) NOT NULL,
    pais VARCHAR(100) NOT NULL,
    latitude DECIMAL(10,8),
    longitude DECIMAL(11,8),
    elevacao_min_m INTEGER,
    elevacao_max_m INTEGER,
    tempo_estimado_min INTEGER, -- tempo estimado em minutos
    numero_curvas INTEGER,
    largura_media_m DECIMAL(5,2),
    status VARCHAR(20) DEFAULT 'ATIVO', -- ATIVO, INATIVO, MANUTENCAO
    observacoes TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Tabela de Corridas
CREATE TABLE IF NOT EXISTS corridas (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    nome VARCHAR(255) NOT NULL,
    descricao TEXT,
    data_hora_inicio TIMESTAMP NOT NULL,
    data_hora_fim TIMESTAMP,
    percurso_id UUID NOT NULL REFERENCES percursos(id),
    tipo_corrida VARCHAR(50) NOT NULL, -- Sprint, Endurance, Trial, etc.
    categoria VARCHAR(50) NOT NULL, -- Rookie, Intermediário, Profissional, Elite
    numero_max_participantes INTEGER DEFAULT 50,
    numero_voltas INTEGER DEFAULT 1,
    taxa_inscricao DECIMAL(10,2) DEFAULT 0.00,
    premio_primeiro_lugar DECIMAL(10,2) DEFAULT 0.00,
    premio_segundo_lugar DECIMAL(10,2) DEFAULT 0.00,
    premio_terceiro_lugar DECIMAL(10,2) DEFAULT 0.00,
    clima VARCHAR(50), -- Ensolarado, Nublado, Chuvoso, etc.
    temperatura_celsius INTEGER,
    condicoes_pista VARCHAR(50), -- Seca, Molhada, Escorregadia
    status VARCHAR(20) DEFAULT 'PLANEJADA', -- PLANEJADA, INSCRICOES_ABERTAS, EM_ANDAMENTO, FINALIZADA, CANCELADA
    organizador VARCHAR(255),
    observacoes TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Tabela de Participações (relaciona pilotos com corridas)
CREATE TABLE IF NOT EXISTS participacoes (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    corrida_id UUID NOT NULL REFERENCES corridas(id) ON DELETE CASCADE,
    piloto_id UUID NOT NULL REFERENCES pilotos(id) ON DELETE CASCADE,
    motocicleta_id UUID NOT NULL REFERENCES motocicletas(id),
    numero_participacao INTEGER NOT NULL, -- número do piloto na corrida
    data_inscricao TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    tempo_largada TIMESTAMP,
    tempo_chegada TIMESTAMP,
    tempo_total_ms BIGINT, -- tempo total em milissegundos
    posicao_final INTEGER,
    numero_voltas_completadas INTEGER DEFAULT 0,
    melhor_volta_ms BIGINT, -- melhor volta em milissegundos
    velocidade_maxima_kmh DECIMAL(6,2),
    velocidade_media_kmh DECIMAL(6,2),
    status_participacao VARCHAR(30) DEFAULT 'INSCRITO', -- INSCRITO, LARGADA, EM_CORRIDA, FINALIZADO, DESQUALIFICADO, ABANDONOU
    motivo_desqualificacao TEXT,
    pontos_conquistados INTEGER DEFAULT 0,
    observacoes TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(corrida_id, piloto_id),
    UNIQUE(corrida_id, numero_participacao)
);

-- Tabela de Eventos em Tempo Real (para Kafka)
CREATE TABLE IF NOT EXISTS eventos_tempo_real (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    participacao_id UUID NOT NULL REFERENCES participacoes(id) ON DELETE CASCADE,
    tipo_evento VARCHAR(50) NOT NULL, -- LARGADA, CHEGADA, VOLTA_COMPLETADA, ULTRAPASSAGEM, INCIDENTE
    timestamp_evento TIMESTAMP NOT NULL,
    latitude DECIMAL(10,8),
    longitude DECIMAL(11,8),
    velocidade_kmh DECIMAL(6,2),
    rpm INTEGER,
    temperatura_motor_celsius INTEGER,
    combustivel_percent DECIMAL(5,2),
    posicao_atual INTEGER,
    volta_atual INTEGER,
    tempo_volta_ms BIGINT,
    dados_adicionais JSONB, -- dados extras em formato JSON
    processado BOOLEAN DEFAULT FALSE,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Tabela de Log de Entregas (para controle mencionado no README)
CREATE TABLE IF NOT EXISTS log_entregas (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    participacao_id UUID NOT NULL REFERENCES participacoes(id),
    tipo_entrega VARCHAR(50) NOT NULL, -- EQUIPAMENTO, COMBUSTIVEL, PNEUS, etc.
    descricao TEXT,
    timestamp_entrega TIMESTAMP NOT NULL,
    responsavel VARCHAR(255),
    status VARCHAR(20) DEFAULT 'PENDENTE', -- PENDENTE, ENTREGUE, CANCELADO
    observacoes TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Índices para otimização
CREATE INDEX IF NOT EXISTS idx_pilotos_status ON pilotos(status);
CREATE INDEX IF NOT EXISTS idx_pilotos_categoria ON pilotos(categoria);
CREATE INDEX IF NOT EXISTS idx_motocicletas_status ON motocicletas(status);
CREATE INDEX IF NOT EXISTS idx_corridas_data ON corridas(data_hora_inicio);
CREATE INDEX IF NOT EXISTS idx_corridas_status ON corridas(status);
CREATE INDEX IF NOT EXISTS idx_participacoes_corrida ON participacoes(corrida_id);
CREATE INDEX IF NOT EXISTS idx_participacoes_piloto ON participacoes(piloto_id);
CREATE INDEX IF NOT EXISTS idx_eventos_participacao ON eventos_tempo_real(participacao_id);
CREATE INDEX IF NOT EXISTS idx_eventos_timestamp ON eventos_tempo_real(timestamp_evento);
CREATE INDEX IF NOT EXISTS idx_eventos_processado ON eventos_tempo_real(processado);

-- Triggers para atualizar updated_at
CREATE OR REPLACE FUNCTION update_updated_at_column()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = CURRENT_TIMESTAMP;
    RETURN NEW;
END;
$$ language 'plpgsql';

CREATE TRIGGER update_pilotos_updated_at BEFORE UPDATE ON pilotos FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();
CREATE TRIGGER update_motocicletas_updated_at BEFORE UPDATE ON motocicletas FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();
CREATE TRIGGER update_percursos_updated_at BEFORE UPDATE ON percursos FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();
CREATE TRIGGER update_corridas_updated_at BEFORE UPDATE ON corridas FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();
CREATE TRIGGER update_participacoes_updated_at BEFORE UPDATE ON participacoes FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();
CREATE TRIGGER update_log_entregas_updated_at BEFORE UPDATE ON log_entregas FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

-- Inserção de dados de exemplo
INSERT INTO pilotos (nome, sobrenome, data_nascimento, nacionalidade, numero_licenca, categoria, experiencia_anos, email)
VALUES 
    ('João', 'Silva', '1990-05-15', 'Brasileiro', 'BR001', 'Profissional', 8, 'joao.silva@email.com'),
    ('Maria', 'Santos', '1985-08-22', 'Brasileira', 'BR002', 'Elite', 12, 'maria.santos@email.com'),
    ('Carlos', 'Oliveira', '1995-12-03', 'Brasileiro', 'BR003', 'Intermediário', 3, 'carlos.oliveira@email.com');

INSERT INTO motocicletas (marca, modelo, ano, cilindrada, tipo, numero_chassi, placa, cor, peso_kg, potencia_hp)
VALUES
    ('Yamaha', 'YZF-R1', 2023, 998, 'Sport', 'YAM123456789', 'ABC-1234', 'Azul', 199.5, 200),
    ('Honda', 'CBR1000RR', 2022, 999, 'Sport', 'HON987654321', 'XYZ-5678', 'Vermelho', 196.0, 214),
    ('Kawasaki', 'Ninja ZX-10R', 2023, 998, 'Sport', 'KAW456789123', 'DEF-9012', 'Verde', 207.0, 203);

INSERT INTO percursos (nome, descricao, distancia_km, dificuldade, tipo_terreno, local, cidade, estado, pais)
VALUES
    ('Circuito Interlagos', 'Famoso autódromo paulista adaptado para motos', 4.309, 'MEDIO', 'Asfalto', 'Autódromo José Carlos Pace', 'São Paulo', 'SP', 'Brasil'),
    ('Trilha da Serra', 'Percurso montanhoso com muitas curvas', 25.5, 'DIFICIL', 'Misto', 'Serra da Mantiqueira', 'Campos do Jordão', 'SP', 'Brasil');

-- Criar usuário para aplicação (opcional)
-- CREATE USER racing_app WITH PASSWORD 'racing_app_password';
-- GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA public TO racing_app;
-- GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA public TO racing_app;