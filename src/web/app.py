import os
import json
import uuid
from datetime import datetime, date
from flask import Flask, render_template, request, redirect, url_for, flash, jsonify
from flask_wtf import FlaskForm
from wtforms import StringField, DateField, SelectField, IntegerField, DecimalField, TextAreaField, HiddenField
from wtforms.validators import DataRequired, Email, Optional, NumberRange
import psycopg2
from psycopg2.extras import RealDictCursor
from kafka import KafkaProducer
from dotenv import load_dotenv

# Carregar variáveis de ambiente
load_dotenv()

app = Flask(__name__)
app.secret_key = os.getenv('SECRET_KEY', 'your-secret-key-here')

# Configurações do banco de dados
DATABASE_CONFIG = {
    'host': os.getenv('POSTGRES_HOST', 'localhost'),
    'port': os.getenv('POSTGRES_PORT', 5432),
    'database': os.getenv('POSTGRES_DB', 'racing_system'),
    'user': os.getenv('POSTGRES_USER', 'postgres'),
    'password': os.getenv('POSTGRES_PASSWORD', 'postgres123')
}

# Configuração do Kafka
KAFKA_CONFIG = {
    'bootstrap_servers': os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092').split(',')
}

def get_db_connection():
    """Conecta ao banco de dados PostgreSQL"""
    try:
        conn = psycopg2.connect(**DATABASE_CONFIG)
        return conn
    except Exception as e:
        app.logger.error(f"Erro ao conectar ao banco: {e}")
        return None

def get_kafka_producer():
    """Cria um produtor Kafka"""
    try:
        producer = KafkaProducer(
            bootstrap_servers=KAFKA_CONFIG['bootstrap_servers'],
            value_serializer=lambda x: json.dumps(x, default=str).encode('utf-8')
        )
        return producer
    except Exception as e:
        app.logger.error(f"Erro ao conectar ao Kafka: {e}")
        return None

# Formulários WTF
class PilotoForm(FlaskForm):
    nome = StringField('Nome', validators=[DataRequired()])
    sobrenome = StringField('Sobrenome', validators=[DataRequired()])
    data_nascimento = DateField('Data de Nascimento', validators=[DataRequired()])
    nacionalidade = StringField('Nacionalidade', validators=[DataRequired()])
    numero_licenca = StringField('Número da Licença', validators=[DataRequired()])
    categoria = SelectField('Categoria', choices=[
        ('Rookie', 'Rookie'),
        ('Intermediário', 'Intermediário'),
        ('Profissional', 'Profissional'),
        ('Elite', 'Elite')
    ], validators=[DataRequired()])
    experiencia_anos = IntegerField('Anos de Experiência', validators=[Optional(), NumberRange(min=0)])
    telefone = StringField('Telefone', validators=[Optional()])
    email = StringField('Email', validators=[Optional(), Email()])
    endereco = TextAreaField('Endereço', validators=[Optional()])

class MotocicletaForm(FlaskForm):
    marca = StringField('Marca', validators=[DataRequired()])
    modelo = StringField('Modelo', validators=[DataRequired()])
    ano = IntegerField('Ano', validators=[DataRequired(), NumberRange(min=1900, max=2030)])
    cilindrada = IntegerField('Cilindrada (cc)', validators=[DataRequired(), NumberRange(min=50)])
    tipo = SelectField('Tipo', choices=[
        ('Sport', 'Sport'),
        ('Naked', 'Naked'),
        ('Adventure', 'Adventure'),
        ('Touring', 'Touring'),
        ('Cruiser', 'Cruiser')
    ], validators=[DataRequired()])
    numero_chassi = StringField('Número do Chassi', validators=[DataRequired()])
    placa = StringField('Placa', validators=[DataRequired()])
    cor = StringField('Cor', validators=[Optional()])
    peso_kg = DecimalField('Peso (kg)', validators=[Optional(), NumberRange(min=0)])
    potencia_hp = IntegerField('Potência (HP)', validators=[Optional(), NumberRange(min=0)])

class PercursoForm(FlaskForm):
    nome = StringField('Nome', validators=[DataRequired()])
    descricao = TextAreaField('Descrição', validators=[Optional()])
    distancia_km = DecimalField('Distância (km)', validators=[DataRequired(), NumberRange(min=0)])
    dificuldade = SelectField('Dificuldade', choices=[
        ('FACIL', 'Fácil'),
        ('MEDIO', 'Médio'),
        ('DIFICIL', 'Difícil'),
        ('EXTREMO', 'Extremo')
    ], validators=[DataRequired()])
    tipo_terreno = SelectField('Tipo de Terreno', choices=[
        ('Asfalto', 'Asfalto'),
        ('Terra', 'Terra'),
        ('Misto', 'Misto')
    ], validators=[DataRequired()])
    local = StringField('Local', validators=[DataRequired()])
    cidade = StringField('Cidade', validators=[DataRequired()])
    estado = StringField('Estado', validators=[DataRequired()])
    pais = StringField('País', validators=[DataRequired()])

class CorridaForm(FlaskForm):
    nome = StringField('Nome', validators=[DataRequired()])
    descricao = TextAreaField('Descrição', validators=[Optional()])
    data_hora_inicio = StringField('Data/Hora de Início', validators=[DataRequired()])
    percurso_id = SelectField('Percurso', coerce=str, validators=[DataRequired()])
    tipo_corrida = SelectField('Tipo de Corrida', choices=[
        ('Sprint', 'Sprint'),
        ('Endurance', 'Endurance'),
        ('Trial', 'Trial'),
        ('Grand Prix', 'Grand Prix')
    ], validators=[DataRequired()])
    categoria = SelectField('Categoria', choices=[
        ('Rookie', 'Rookie'),
        ('Intermediário', 'Intermediário'),
        ('Profissional', 'Profissional'),
        ('Elite', 'Elite')
    ], validators=[DataRequired()])
    numero_max_participantes = IntegerField('Máximo de Participantes', validators=[DataRequired(), NumberRange(min=1)])
    numero_voltas = IntegerField('Número de Voltas', validators=[DataRequired(), NumberRange(min=1)])

# Rotas principais
@app.route('/')
def index():
    """Página inicial com dashboard"""
    conn = get_db_connection()
    if not conn:
        flash('Erro ao conectar ao banco de dados', 'error')
        return render_template('error.html')
    
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cursor:
            # Estatísticas gerais
            cursor.execute("SELECT COUNT(*) as total FROM pilotos WHERE status = 'ATIVO'")
            total_pilotos = cursor.fetchone()['total']
            
            cursor.execute("SELECT COUNT(*) as total FROM motocicletas WHERE status = 'DISPONIVEL'")
            total_motos = cursor.fetchone()['total']
            
            cursor.execute("SELECT COUNT(*) as total FROM corridas WHERE status IN ('PLANEJADA', 'INSCRICOES_ABERTAS')")
            corridas_ativas = cursor.fetchone()['total']
            
            cursor.execute("SELECT COUNT(*) as total FROM percursos WHERE status = 'ATIVO'")
            total_percursos = cursor.fetchone()['total']
            
        stats = {
            'pilotos': total_pilotos,
            'motocicletas': total_motos,
            'corridas': corridas_ativas,
            'percursos': total_percursos
        }
        
        return render_template('dashboard.html', stats=stats)
        
    except Exception as e:
        app.logger.error(f"Erro ao buscar estatísticas: {e}")
        flash('Erro ao carregar dados do dashboard', 'error')
        return render_template('dashboard.html', stats={})
    finally:
        conn.close()

# Rotas de Pilotos
@app.route('/pilotos')
def pilotos_list():
    """Lista todos os pilotos"""
    conn = get_db_connection()
    if not conn:
        flash('Erro ao conectar ao banco de dados', 'error')
        return render_template('error.html')
    
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cursor:
            cursor.execute("""
                SELECT id, nome, sobrenome, nacionalidade, categoria, 
                       numero_licenca, experiencia_anos, status
                FROM pilotos 
                ORDER BY nome, sobrenome
            """)
            pilotos = cursor.fetchall()
        
        return render_template('pilotos/list.html', pilotos=pilotos)
        
    except Exception as e:
        app.logger.error(f"Erro ao buscar pilotos: {e}")
        flash('Erro ao carregar lista de pilotos', 'error')
        return render_template('pilotos/list.html', pilotos=[])
    finally:
        conn.close()

@app.route('/pilotos/novo', methods=['GET', 'POST'])
def pilotos_create():
    """Cria um novo piloto"""
    form = PilotoForm()
    
    if form.validate_on_submit():
        conn = get_db_connection()
        if not conn:
            flash('Erro ao conectar ao banco de dados', 'error')
            return render_template('pilotos/form.html', form=form, title='Novo Piloto')
        
        try:
            with conn.cursor() as cursor:
                cursor.execute("""
                    INSERT INTO pilotos (nome, sobrenome, data_nascimento, nacionalidade, 
                                       numero_licenca, categoria, experiencia_anos, telefone, email, endereco)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    RETURNING id
                """, (
                    form.nome.data, form.sobrenome.data, form.data_nascimento.data,
                    form.nacionalidade.data, form.numero_licenca.data, form.categoria.data,
                    form.experiencia_anos.data, form.telefone.data, form.email.data, form.endereco.data
                ))
                
                piloto_id = cursor.fetchone()[0]
                conn.commit()
                
                # Publicar evento no Kafka
                producer = get_kafka_producer()
                if producer:
                    event = {
                        'event_type': 'PILOTO_CRIADO',
                        'piloto_id': str(piloto_id),
                        'nome': form.nome.data,
                        'sobrenome': form.sobrenome.data,
                        'categoria': form.categoria.data,
                        'timestamp': datetime.now().isoformat()
                    }
                    producer.send('pilot-events', event)
                    producer.flush()
                
                flash('Piloto criado com sucesso!', 'success')
                return redirect(url_for('pilotos_list'))
                
        except Exception as e:
            app.logger.error(f"Erro ao criar piloto: {e}")
            flash('Erro ao criar piloto', 'error')
        finally:
            conn.close()
    
    return render_template('pilotos/form.html', form=form, title='Novo Piloto')

# Rotas de Motocicletas
@app.route('/motocicletas')
def motocicletas_list():
    """Lista todas as motocicletas"""
    conn = get_db_connection()
    if not conn:
        flash('Erro ao conectar ao banco de dados', 'error')
        return render_template('error.html')
    
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cursor:
            cursor.execute("""
                SELECT m.id, m.marca, m.modelo, m.ano, m.cilindrada, m.tipo, 
                       m.placa, m.status, p.nome as proprietario_nome
                FROM motocicletas m
                LEFT JOIN pilotos p ON m.proprietario_id = p.id
                ORDER BY m.marca, m.modelo
            """)
            motocicletas = cursor.fetchall()
        
        return render_template('motocicletas/list.html', motocicletas=motocicletas)
        
    except Exception as e:
        app.logger.error(f"Erro ao buscar motocicletas: {e}")
        flash('Erro ao carregar lista de motocicletas', 'error')
        return render_template('motocicletas/list.html', motocicletas=[])
    finally:
        conn.close()

@app.route('/motocicletas/nova', methods=['GET', 'POST'])
def motocicletas_create():
    """Cria uma nova motocicleta"""
    form = MotocicletaForm()
    
    if form.validate_on_submit():
        conn = get_db_connection()
        if not conn:
            flash('Erro ao conectar ao banco de dados', 'error')
            return render_template('motocicletas/form.html', form=form, title='Nova Motocicleta')
        
        try:
            with conn.cursor() as cursor:
                cursor.execute("""
                    INSERT INTO motocicletas (marca, modelo, ano, cilindrada, tipo, 
                                            numero_chassi, placa, cor, peso_kg, potencia_hp)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    RETURNING id
                """, (
                    form.marca.data, form.modelo.data, form.ano.data, form.cilindrada.data,
                    form.tipo.data, form.numero_chassi.data, form.placa.data,
                    form.cor.data, form.peso_kg.data, form.potencia_hp.data
                ))
                
                moto_id = cursor.fetchone()[0]
                conn.commit()
                
                # Publicar evento no Kafka
                producer = get_kafka_producer()
                if producer:
                    event = {
                        'event_type': 'MOTOCICLETA_CRIADA',
                        'motocicleta_id': str(moto_id),
                        'marca': form.marca.data,
                        'modelo': form.modelo.data,
                        'ano': form.ano.data,
                        'timestamp': datetime.now().isoformat()
                    }
                    producer.send('motorcycle-events', event)
                    producer.flush()
                
                flash('Motocicleta criada com sucesso!', 'success')
                return redirect(url_for('motocicletas_list'))
                
        except Exception as e:
            app.logger.error(f"Erro ao criar motocicleta: {e}")
            flash('Erro ao criar motocicleta', 'error')
        finally:
            conn.close()
    
    return render_template('motocicletas/form.html', form=form, title='Nova Motocicleta')

# Rotas de Percursos
@app.route('/percursos')
def percursos_list():
    """Lista todos os percursos"""
    conn = get_db_connection()
    if not conn:
        flash('Erro ao conectar ao banco de dados', 'error')
        return render_template('error.html')
    
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cursor:
            cursor.execute("""
                SELECT id, nome, distancia_km, dificuldade, tipo_terreno, 
                       cidade, estado, status
                FROM percursos 
                ORDER BY nome
            """)
            percursos = cursor.fetchall()
        
        return render_template('percursos/list.html', percursos=percursos)
        
    except Exception as e:
        app.logger.error(f"Erro ao buscar percursos: {e}")
        flash('Erro ao carregar lista de percursos', 'error')
        return render_template('percursos/list.html', percursos=[])
    finally:
        conn.close()

@app.route('/percursos/novo', methods=['GET', 'POST'])
def percursos_create():
    """Cria um novo percurso"""
    form = PercursoForm()
    
    if form.validate_on_submit():
        conn = get_db_connection()
        if not conn:
            flash('Erro ao conectar ao banco de dados', 'error')
            return render_template('percursos/form.html', form=form, title='Novo Percurso')
        
        try:
            with conn.cursor() as cursor:
                cursor.execute("""
                    INSERT INTO percursos (nome, descricao, distancia_km, dificuldade, 
                                         tipo_terreno, local, cidade, estado, pais)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                    RETURNING id
                """, (
                    form.nome.data, form.descricao.data, form.distancia_km.data,
                    form.dificuldade.data, form.tipo_terreno.data, form.local.data,
                    form.cidade.data, form.estado.data, form.pais.data
                ))
                
                percurso_id = cursor.fetchone()[0]
                conn.commit()
                
                flash('Percurso criado com sucesso!', 'success')
                return redirect(url_for('percursos_list'))
                
        except Exception as e:
            app.logger.error(f"Erro ao criar percurso: {e}")
            flash('Erro ao criar percurso', 'error')
        finally:
            conn.close()
    
    return render_template('percursos/form.html', form=form, title='Novo Percurso')

# Rotas de Corridas
@app.route('/corridas')
def corridas_list():
    """Lista todas as corridas"""
    conn = get_db_connection()
    if not conn:
        flash('Erro ao conectar ao banco de dados', 'error')
        return render_template('error.html')
    
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cursor:
            cursor.execute("""
                SELECT c.id, c.nome, c.data_hora_inicio, c.tipo_corrida, 
                       c.categoria, c.status, p.nome as percurso_nome
                FROM corridas c
                JOIN percursos p ON c.percurso_id = p.id
                ORDER BY c.data_hora_inicio DESC
            """)
            corridas = cursor.fetchall()
        
        return render_template('corridas/list.html', corridas=corridas)
        
    except Exception as e:
        app.logger.error(f"Erro ao buscar corridas: {e}")
        flash('Erro ao carregar lista de corridas', 'error')
        return render_template('corridas/list.html', corridas=[])
    finally:
        conn.close()

@app.route('/corridas/nova', methods=['GET', 'POST'])
def corridas_create():
    """Cria uma nova corrida"""
    form = CorridaForm()
    
    # Carregar percursos para o select
    conn = get_db_connection()
    if conn:
        try:
            with conn.cursor(cursor_factory=RealDictCursor) as cursor:
                cursor.execute("SELECT id, nome FROM percursos WHERE status = 'ATIVO' ORDER BY nome")
                percursos = cursor.fetchall()
                form.percurso_id.choices = [(str(p['id']), p['nome']) for p in percursos]
        except Exception as e:
            app.logger.error(f"Erro ao carregar percursos: {e}")
            form.percurso_id.choices = []
        finally:
            conn.close()
    
    if form.validate_on_submit():
        conn = get_db_connection()
        if not conn:
            flash('Erro ao conectar ao banco de dados', 'error')
            return render_template('corridas/form.html', form=form, title='Nova Corrida')
        
        try:
            # Converter string de data/hora para datetime
            data_hora = datetime.strptime(form.data_hora_inicio.data, '%Y-%m-%dT%H:%M')
            
            with conn.cursor() as cursor:
                cursor.execute("""
                    INSERT INTO corridas (nome, descricao, data_hora_inicio, percurso_id, 
                                        tipo_corrida, categoria, numero_max_participantes, numero_voltas)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                    RETURNING id
                """, (
                    form.nome.data, form.descricao.data, data_hora,
                    form.percurso_id.data, form.tipo_corrida.data, form.categoria.data,
                    form.numero_max_participantes.data, form.numero_voltas.data
                ))
                
                corrida_id = cursor.fetchone()[0]
                conn.commit()
                
                # Publicar evento no Kafka
                producer = get_kafka_producer()
                if producer:
                    event = {
                        'event_type': 'CORRIDA_CRIADA',
                        'corrida_id': str(corrida_id),
                        'nome': form.nome.data,
                        'categoria': form.categoria.data,
                        'data_hora_inicio': data_hora.isoformat(),
                        'timestamp': datetime.now().isoformat()
                    }
                    producer.send('racing-events', event)
                    producer.flush()
                
                flash('Corrida criada com sucesso!', 'success')
                return redirect(url_for('corridas_list'))
                
        except Exception as e:
            app.logger.error(f"Erro ao criar corrida: {e}")
            flash('Erro ao criar corrida', 'error')
        finally:
            conn.close()
    
    return render_template('corridas/form.html', form=form, title='Nova Corrida')

# Rota para página de importação em massa (funcionalidade bônus)
@app.route('/importacao')
def importacao():
    """Página de importação em massa com DuckDB-WASM"""
    return render_template('importacao.html')

@app.route('/api/corridas/<corrida_id>/participacoes')
def api_participacoes(corrida_id):
    """API para buscar participações de uma corrida"""
    conn = get_db_connection()
    if not conn:
        return jsonify({'error': 'Erro ao conectar ao banco'}), 500
    
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cursor:
            cursor.execute("""
                SELECT p.id, p.numero_participacao, p.posicao_final, p.tempo_total_ms,
                       pi.nome as piloto_nome, m.marca as moto_marca, m.modelo as moto_modelo
                FROM participacoes p
                JOIN pilotos pi ON p.piloto_id = pi.id
                JOIN motocicletas m ON p.motocicleta_id = m.id
                WHERE p.corrida_id = %s
                ORDER BY p.posicao_final NULLS LAST, p.numero_participacao
            """, (corrida_id,))
            participacoes = cursor.fetchall()
        
        return jsonify([dict(p) for p in participacoes])
        
    except Exception as e:
        app.logger.error(f"Erro ao buscar participações: {e}")
        return jsonify({'error': 'Erro ao buscar participações'}), 500
    finally:
        conn.close()

if __name__ == '__main__':
    app.run(host='0.0.0.0', port=8080, debug=True)