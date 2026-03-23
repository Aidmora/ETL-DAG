# =============================================================================
# TAREA - ETL Pipeline Orquestado con Airflow
# =============================================================================
#
# Objetivo: Construir un pipeline ETL completo que:
#   1. Extraiga posts desde una API pública (JSONPlaceholder)
#   2. Aplique una transformación filtrando los posts relevantes
#   3. Cargue los resultados en la base de datos Postgres
#
# Referencia:
#   - Para el TaskFlow API (@dag, @task): revisar 04_ejercicio_01.py
#   - Para el PostgresHook: revisar 04_ejercicio_01.py -> save_users_extended()
#   - Para pasar datos entre tareas: revisar 03_ejercicio.py (XComs)
#
# Entorno:
#   - Conexión Postgres: 'postgres_datapath'
#   - API a consumir: https://jsonplaceholder.typicode.com/posts
# =============================================================================

from airflow.decorators import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.utils.dates import days_ago
from datetime import timedelta
import requests

default_args = {
    'owner': 'alumno',
    'depends_on_past': False,
    'start_date': days_ago(1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}


@dag(
    dag_id='tarea_etl_posts',
    default_args=default_args,
    schedule_interval='@daily',
    start_date=days_ago(1),
    tags=['tarea', 'etl', 'postgres'],
    catchup=False
)
def etl_posts_flow():

    # -------------------------------------------------------------------------
    # TAREA 1: EXTRACCIÓN
    # -------------------------------------------------------------------------
    @task()
    def extract_posts():
        """
        Extrae todos los posts desde la API de JSONPlaceholder.
        Endpoint: https://jsonplaceholder.typicode.com/posts
        """
        url = "https://jsonplaceholder.typicode.com/posts"

        response = requests.get(url)
        response.raise_for_status()

        return response.json()


    # -------------------------------------------------------------------------
    # TAREA 2: TRANSFORMACIÓN
    # -------------------------------------------------------------------------
    @task()
    def transform_posts(posts: list):
        """
        Filtra y enriquece los posts con las siguientes reglas:
          - Conservar solo los posts cuyo título tenga MÁS DE 5 PALABRAS
          - Agregar un campo 'word_count' con el conteo de palabras del título
        """
        if not posts:
            return []

        transformed = []

        for post in posts:
            title = post.get('title', '')
            word_count = len(title.split())

            if word_count > 5:
                transformed.append({
                    'id': post.get('id'),
                    'user_id': post.get('userId'),
                    'title': title,
                    'body': post.get('body'),
                    'word_count': word_count,
                })

        print(f"Posts después del filtro: {len(transformed)} de {len(posts)}")
        return transformed


    # -------------------------------------------------------------------------
    # TAREA 3: CARGA A POSTGRES
    # -------------------------------------------------------------------------
    @task()
    def load_to_postgres(posts: list):
        """
        Guarda los posts transformados en la tabla 'posts_filtered' en Postgres.

        Estructura de la tabla:
            id         INT PRIMARY KEY
            user_id    INT
            title      TEXT
            body       TEXT
            word_count INT
        """
        if not posts:
            print("No hay posts para cargar.")
            return

        # 4.1 Crear el hook
        pg_hook = PostgresHook(postgres_conn_id='postgres_datapath')

        # 4.2 Crear la tabla si no existe
        create_sql = """
        CREATE TABLE IF NOT EXISTS posts_filtered (
            id         INT PRIMARY KEY,
            user_id    INT,
            title      TEXT,
            body       TEXT,
            word_count INT
        );
        """
        pg_hook.run(create_sql)

        # 4.3 Limpiar la tabla antes de insertar
        pg_hook.run("TRUNCATE TABLE posts_filtered")

        # 4.4 Preparar e insertar las filas
        rows_to_insert = []
        for post in posts:
            row = (
                post['id'],
                post['user_id'],
                post['title'],
                post['body'],
                post['word_count'],
            )
            rows_to_insert.append(row)

        pg_hook.insert_rows(
            table='posts_filtered',
            rows=rows_to_insert,
            target_fields=['id', 'user_id', 'title', 'body', 'word_count']
        )

        print(f"Cargados {len(posts)} posts en la tabla posts_filtered")


    # -------------------------------------------------------------------------
    # FLUJO DEL PIPELINE
    # -------------------------------------------------------------------------
    raw_posts = extract_posts()
    filtered_posts = transform_posts(raw_posts)
    load_to_postgres(filtered_posts)


dag_instance = etl_posts_flow()