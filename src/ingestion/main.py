import os
import json
import uuid
import time
import random
import logging
from datetime import datetime, timedelta
from typing import Dict, List, Optional

import psycopg2
from psycopg2.extras import RealDictCursor
from kafka import KafkaProducer
from faker import Faker
from dotenv import load_dotenv
import schedule

# Carregar variáveis de ambiente
load_dotenv()

# Configurar logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Configurações
DATABASE_CONFIG = {
    'host': os.getenv('POSTGRES_HOST', 'localhost'),
    'port': os.getenv('POSTGRES_PORT', 5432),
    'database': os.getenv('POSTGRES_DB', 'racing_system'),
    'user': os.getenv('POSTGRES_USER', 'postgres'),
    'password': os.getenv('POSTGRES_PASSWORD', 'postgres123')
}

KAFKA_CONFIG = {
    'bootstrap_servers': os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092').split(',')
}

# Inicializar Faker com localização brasileira
fake = Faker('pt_BR')

class DataGenerator:
    def __init__(self):
        self.db_conn = None
        self.kafka_producer = None
        self.connect_database()
        self.connect_kafka()
        
    def connect_database(self):
        """Conecta ao banco de dados PostgreSQL"""
        try:
            self.db_conn = psycopg2.connect(**DATABASE_CONFIG)
            logger.info("Conectado ao banco de dados PostgreSQL")
        except Exception as e:
            logger.error(f"Erro ao conectar ao banco: {e}")
            raise

    def connect_kafka(self):
        """Conecta ao Kafka"""
        try:
            self.kafka_producer = KafkaProducer(
                bootstrap_servers=KAFKA_CONFIG['bootstrap_servers'],
                value_serializer=lambda x: json.dumps(x, default=str).encode('utf-8'),
                acks='all',
                retries=3
            )
            logger.info("Conectado ao Kafka")
        except Exception as e:
            logger.error(f"Erro ao conectar ao Kafka: {e}")
            raise

    def generate_pilot(self) -> Dict:
        """Gera dados fictícios de um piloto"""
        categorias = ['Rookie', 'Intermediário', 'Profissional', 'Elite']
        
        return {
            'id': str(uuid.uuid4()),
            'nome': fake.first_name(),
            'sobrenome': fake.last_name(),
            'data_nascimento': fake.date_of_birth(minimum_age=18, maximum_age=50),
            'nacionalidade': fake.random_element(['Brasileiro', 'Argentino', 'Chileno', 'Colombiano', 'Uruguaio']),
            'numero_licenca': f"BR{fake.random_int(1000, 9999)}",
            'categoria': fake.random_element(categorias),
            'experiencia_anos': fake.random_int(0, 25),
            'telefone': fake.phone_number(),
            'email': fake.email(),
            'endereco': fake.address(),
            'status': 'ATIVO'
        }

    def generate_motorcycle(self) -> Dict:
        """Gera dados fictícios de uma motocicleta"""
        marcas_modelos = {
            'Yamaha': ['YZF-R1', 'YZF-R6', 'MT-09', 'MT-07', 'XSR900'],
            'Honda': ['CBR1000RR', 'CBR600RR', 'CB650R', 'CB1000R', 'CRF1000L'],
            'Kawasaki': ['Ninja ZX-10R', 'Ninja ZX-6R', 'Z900', 'Z650', 'Versys 650'],
            'Ducati': ['Panigale V4', 'Monster 821', 'Scrambler', 'Multistrada', 'Diavel'],
            'BMW': ['S1000RR', 'R1250GS', 'F850GS', 'R1250R', 'S1000XR'],
            'Suzuki': ['GSX-R1000', 'GSX-R600', 'GSX-S750', 'V-Strom 650', 'SV650']
        }
        
        marca = fake.random_element(list(marcas_modelos.keys()))
        modelo = fake.random_element(marcas_modelos[marca])
        
        cilindradas = {
            'R1': 998, 'R6': 599, 'CBR1000RR': 999, 'CBR600RR': 599,
            'ZX-10R': 998, 'ZX-6R': 636, 'GSX-R1000': 999, 'GSX-R600': 599
        }
        
        cilindrada = cilindradas.get(modelo.split('-')[-1], fake.random_int(300, 1200))
        
        return {
            'id': str(uuid.uuid4()),
            'marca': marca,
            'modelo': modelo,
            'ano': fake.random_int(2015, 2024),
            'cilindrada': cilindrada,
            'tipo': fake.random_element(['Sport', 'Naked', 'Adventure', 'Touring', 'Cruiser']),
            'numero_chassi': fake.bothify('???#########'),
            'placa': fake.license_plate(),
            'cor': fake.color_name(),
            'peso_kg': fake.random_int(150, 250),
            'potencia_hp': fake.random_int(50, 200),
            'velocidade_maxima_kmh': fake.random_int(200, 350),
            'status': 'DISPONIVEL'
        }

    def generate_track(self) -> Dict:
        """Gera dados fictícios de um percurso"""
        cidades_brasil = [
            ('São Paulo', 'SP'), ('Rio de Janeiro', 'RJ'), ('Brasília', 'DF'),
            ('Belo Horizonte', 'MG'), ('Porto Alegre', 'RS'), ('Curitiba', 'PR'),
            ('Salvador', 'BA'), ('Fortaleza', 'CE'), ('Recife', 'PE'), ('Goiânia', 'GO')
        ]
        
        cidade, estado = fake.random_element(cidades_brasil)
        
        return {
            'id': str(uuid.uuid4()),
            'nome': f"Circuito {fake.last_name()}",
            'descricao': fake.text(max_nb_chars=200),
            'distancia_km': round(fake.random.uniform(2.0, 50.0), 2),
            'dificuldade': fake.random_element(['FACIL', 'MEDIO', 'DIFICIL', 'EXTREMO']),
            'tipo_terreno': fake.random_element(['Asfalto', 'Terra', 'Misto']),
            'local': f"Autódromo {fake.last_name()}",
            'cidade': cidade,
            'estado': estado,
            'pais': 'Brasil',
            'latitude': fake.latitude(),
            'longitude': fake.longitude(),
            'elevacao_min_m': fake.random_int(500, 800),
            'elevacao_max_m': fake.random_int(800, 1500),
            'tempo_estimado_min': fake.random_int(60, 180),
            'numero_curvas': fake.random_int(8, 25),
            'largura_media_m': round(fake.random.uniform(8.0, 15.0), 2),
            'status': 'ATIVO'
        }

    def generate_race(self, track_id: str) -> Dict:
        """Gera dados fictícios de uma corrida"""
        data_inicio = fake.date_time_between(start_date='-30d', end_date='+60d')
        
        return {
            'id': str(uuid.uuid4()),
            'nome': f"Grande Prêmio {fake.city()}",
            'descricao': fake.text(max_nb_chars=300),
            'data_hora_inicio': data_inicio,
            'data_hora_fim': None,
            'percurso_id': track_id,
            'tipo_corrida': fake.random_element(['Sprint', 'Endurance', 'Trial', 'Grand Prix']),
            'categoria': fake.random_element(['Rookie', 'Intermediário', 'Profissional', 'Elite']),
            'numero_max_participantes': fake.random_int(20, 50),
            'numero_voltas': fake.random_int(10, 50),
            'taxa_inscricao': round(fake.random.uniform(100.0, 1000.0), 2),
            'premio_primeiro_lugar': round(fake.random.uniform(5000.0, 50000.0), 2),
            'premio_segundo_lugar': round(fake.random.uniform(2000.0, 25000.0), 2),
            'premio_terceiro_lugar': round(fake.random.uniform(1000.0, 15000.0), 2),
            'clima': fake.random_element(['Ensolarado', 'Nublado', 'Chuvoso', 'Parcialmente Nublado']),
            'temperatura_celsius': fake.random_int(15, 35),
            'condicoes_pista': fake.random_element(['Seca', 'Molhada', 'Escorregadia']),
            'status': fake.random_element(['PLANEJADA', 'INSCRICOES_ABERTAS', 'EM_ANDAMENTO', 'FINALIZADA']),
            'organizador': fake.company()
        }

    def generate_real_time_event(self, participation_id: str) -> Dict:
        """Gera eventos em tempo real para uma participação"""
        return {
            'id': str(uuid.uuid4()),
            'participacao_id': participation_id,
            'tipo_evento': fake.random_element([
                'LARGADA', 'CHEGADA', 'VOLTA_COMPLETADA', 
                'ULTRAPASSAGEM', 'INCIDENTE', 'PIT_STOP'
            ]),
            'timestamp_evento': fake.date_time_between(start_date='-1h', end_date='now'),
            'latitude': fake.latitude(),
            'longitude': fake.longitude(),
            'velocidade_kmh': round(fake.random.uniform(50.0, 300.0), 2),
            'rpm': fake.random_int(3000, 12000),
            'temperatura_motor_celsius': fake.random_int(70, 110),
            'combustivel_percent': round(fake.random.uniform(0.0, 100.0), 2),
            'posicao_atual': fake.random_int(1, 30),
            'volta_atual': fake.random_int(1, 50),
            'tempo_volta_ms': fake.random_int(60000, 180000),  # 1-3 minutos em ms
            'dados_adicionais': {
                'pneu_pressao': round(fake.random.uniform(1.8, 2.5), 2),
                'freio_temperatura': fake.random_int(200, 600),
                'marcha': fake.random_int(1, 6)
            },
            'processado': False
        }

    def insert_pilot(self, pilot_data: Dict) -> str:
        """Insere piloto no banco de dados"""
        try:
            with self.db_conn.cursor() as cursor:
                cursor.execute("""
                    INSERT INTO pilotos (id, nome, sobrenome, data_nascimento, nacionalidade, 
                                       numero_licenca, categoria, experiencia_anos, telefone, email, endereco, status)
                    VALUES (%(id)s, %(nome)s, %(sobrenome)s, %(data_nascimento)s, %(nacionalidade)s, 
                            %(numero_licenca)s, %(categoria)s, %(experiencia_anos)s, %(telefone)s, %(email)s, %(endereco)s, %(status)s)
                    ON CONFLICT (numero_licenca) DO NOTHING
                    RETURNING id
                """, pilot_data)
                
                result = cursor.fetchone()
                if result:
                    self.db_conn.commit()
                    return result[0]
                else:
                    return pilot_data['id']  # Já existe
                    
        except Exception as e:
            logger.error(f"Erro ao inserir piloto: {e}")
            self.db_conn.rollback()
            raise

    def insert_motorcycle(self, motorcycle_data: Dict) -> str:
        """Insere motocicleta no banco de dados"""
        try:
            with self.db_conn.cursor() as cursor:
                cursor.execute("""
                    INSERT INTO motocicletas (id, marca, modelo, ano, cilindrada, tipo, 
                                            numero_chassi, placa, cor, peso_kg, potencia_hp, 
                                            velocidade_maxima_kmh, status)
                    VALUES (%(id)s, %(marca)s, %(modelo)s, %(ano)s, %(cilindrada)s, %(tipo)s, 
                            %(numero_chassi)s, %(placa)s, %(cor)s, %(peso_kg)s, %(potencia_hp)s, 
                            %(velocidade_maxima_kmh)s, %(status)s)
                    ON CONFLICT (numero_chassi) DO NOTHING
                    RETURNING id
                """, motorcycle_data)
                
                result = cursor.fetchone()
                if result:
                    self.db_conn.commit()
                    return result[0]
                else:
                    return motorcycle_data['id']  # Já existe
                    
        except Exception as e:
            logger.error(f"Erro ao inserir motocicleta: {e}")
            self.db_conn.rollback()
            raise

    def insert_track(self, track_data: Dict) -> str:
        """Insere percurso no banco de dados"""
        try:
            with self.db_conn.cursor() as cursor:
                cursor.execute("""
                    INSERT INTO percursos (id, nome, descricao, distancia_km, dificuldade, tipo_terreno, 
                                         local, cidade, estado, pais, latitude, longitude, 
                                         elevacao_min_m, elevacao_max_m, tempo_estimado_min, 
                                         numero_curvas, largura_media_m, status)
                    VALUES (%(id)s, %(nome)s, %(descricao)s, %(distancia_km)s, %(dificuldade)s, %(tipo_terreno)s, 
                            %(local)s, %(cidade)s, %(estado)s, %(pais)s, %(latitude)s, %(longitude)s, 
                            %(elevacao_min_m)s, %(elevacao_max_m)s, %(tempo_estimado_min)s, 
                            %(numero_curvas)s, %(largura_media_m)s, %(status)s)
                    RETURNING id
                """, track_data)
                
                result = cursor.fetchone()
                self.db_conn.commit()
                return result[0]
                
        except Exception as e:
            logger.error(f"Erro ao inserir percurso: {e}")
            self.db_conn.rollback()
            raise

    def insert_race(self, race_data: Dict) -> str:
        """Insere corrida no banco de dados"""
        try:
            with self.db_conn.cursor() as cursor:
                cursor.execute("""
                    INSERT INTO corridas (id, nome, descricao, data_hora_inicio, data_hora_fim, 
                                        percurso_id, tipo_corrida, categoria, numero_max_participantes, 
                                        numero_voltas, taxa_inscricao, premio_primeiro_lugar, 
                                        premio_segundo_lugar, premio_terceiro_lugar, clima, 
                                        temperatura_celsius, condicoes_pista, status, organizador)
                    VALUES (%(id)s, %(nome)s, %(descricao)s, %(data_hora_inicio)s, %(data_hora_fim)s, 
                            %(percurso_id)s, %(tipo_corrida)s, %(categoria)s, %(numero_max_participantes)s, 
                            %(numero_voltas)s, %(taxa_inscricao)s, %(premio_primeiro_lugar)s, 
                            %(premio_segundo_lugar)s, %(premio_terceiro_lugar)s, %(clima)s, 
                            %(temperatura_celsius)s, %(condicoes_pista)s, %(status)s, %(organizador)s)
                    RETURNING id
                """, race_data)
                
                result = cursor.fetchone()
                self.db_conn.commit()
                return result[0]
                
        except Exception as e:
            logger.error(f"Erro ao inserir corrida: {e}")
            self.db_conn.rollback()
            raise

    def publish_to_kafka(self, topic: str, data: Dict):
        """Publica evento no Kafka"""
        try:
            # Adicionar timestamp ao evento
            event_data = {
                **data,
                'timestamp': datetime.now().isoformat(),
                'event_source': 'data_generator'
            }
            
            self.kafka_producer.send(topic, event_data)
            self.kafka_producer.flush()
            logger.debug(f"Evento publicado no tópico {topic}")
            
        except Exception as e:
            logger.error(f"Erro ao publicar no Kafka: {e}")

    def generate_batch_data(self, batch_size: int = 10):
        """Gera um lote de dados fictícios"""
        logger.info(f"Gerando lote de {batch_size} registros...")
        
        # Gerar pilotos
        for i in range(batch_size):
            try:
                pilot_data = self.generate_pilot()
                pilot_id = self.insert_pilot(pilot_data)
                
                # Publicar evento de piloto criado
                self.publish_to_kafka('pilot-events', {
                    'event_type': 'PILOTO_CRIADO',
                    'piloto_id': pilot_id,
                    'nome': pilot_data['nome'],
                    'sobrenome': pilot_data['sobrenome'],
                    'categoria': pilot_data['categoria']
                })
                
            except Exception as e:
                logger.error(f"Erro ao processar piloto {i}: {e}")
        
        # Gerar motocicletas
        for i in range(batch_size):
            try:
                motorcycle_data = self.generate_motorcycle()
                motorcycle_id = self.insert_motorcycle(motorcycle_data)
                
                # Publicar evento de motocicleta criada
                self.publish_to_kafka('motorcycle-events', {
                    'event_type': 'MOTOCICLETA_CRIADA',
                    'motocicleta_id': motorcycle_id,
                    'marca': motorcycle_data['marca'],
                    'modelo': motorcycle_data['modelo'],
                    'ano': motorcycle_data['ano']
                })
                
            except Exception as e:
                logger.error(f"Erro ao processar motocicleta {i}: {e}")
        
        # Gerar alguns percursos e corridas
        if batch_size >= 5:
            for i in range(max(1, batch_size // 5)):
                try:
                    track_data = self.generate_track()
                    track_id = self.insert_track(track_data)
                    
                    # Gerar corrida para este percurso
                    race_data = self.generate_race(track_id)
                    race_id = self.insert_race(race_data)
                    
                    # Publicar evento de corrida criada
                    self.publish_to_kafka('racing-events', {
                        'event_type': 'CORRIDA_CRIADA',
                        'corrida_id': race_id,
                        'nome': race_data['nome'],
                        'categoria': race_data['categoria'],
                        'data_hora_inicio': race_data['data_hora_inicio'].isoformat()
                    })
                    
                except Exception as e:
                    logger.error(f"Erro ao processar percurso/corrida {i}: {e}")
        
        logger.info(f"Lote de {batch_size} registros processado com sucesso")

    def generate_real_time_events(self, count: int = 50):
        """Gera eventos em tempo real simulados"""
        logger.info(f"Gerando {count} eventos em tempo real...")
        
        try:
            # Buscar participações existentes
            with self.db_conn.cursor(cursor_factory=RealDictCursor) as cursor:
                cursor.execute("""
                    SELECT id FROM participacoes 
                    WHERE status_participacao IN ('EM_CORRIDA', 'LARGADA')
                    LIMIT 20
                """)
                participacoes = cursor.fetchall()
            
            if not participacoes:
                logger.warning("Nenhuma participação ativa encontrada para gerar eventos")
                return
            
            for i in range(count):
                try:
                    # Selecionar participação aleatória
                    participacao = fake.random_element(participacoes)
                    
                    # Gerar evento
                    event_data = self.generate_real_time_event(participacao['id'])
                    
                    # Publicar no Kafka
                    self.publish_to_kafka('racing-events', {
                        'event_type': 'EVENTO_TEMPO_REAL',
                        **event_data
                    })
                    
                    # Pequena pausa para simular tempo real
                    time.sleep(0.1)
                    
                except Exception as e:
                    logger.error(f"Erro ao processar evento {i}: {e}")
        
        except Exception as e:
            logger.error(f"Erro ao gerar eventos em tempo real: {e}")

    def close_connections(self):
        """Fecha conexões"""
        if self.db_conn:
            self.db_conn.close()
        if self.kafka_producer:
            self.kafka_producer.close()

def main():
    """Função principal"""
    logger.info("Iniciando gerador de dados...")
    
    generator = DataGenerator()
    
    try:
        # Gerar dados iniciais
        logger.info("Gerando dados iniciais...")
        generator.generate_batch_data(batch_size=20)
        
        # Configurar agenda para execução periódica
        schedule.every(5).minutes.do(lambda: generator.generate_batch_data(10))
        schedule.every(1).minutes.do(lambda: generator.generate_real_time_events(20))
        
        logger.info("Agendamento configurado. Executando...")
        
        # Loop principal
        while True:
            schedule.run_pending()
            time.sleep(30)  # Verificar a cada 30 segundos
            
    except KeyboardInterrupt:
        logger.info("Interrompido pelo usuário")
    except Exception as e:
        logger.error(f"Erro durante execução: {e}")
    finally:
        generator.close_connections()
        logger.info("Gerador de dados finalizado")

if __name__ == "__main__":
    main()