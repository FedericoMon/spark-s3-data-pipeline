# Objetivo del Script
#         Crea y Procesa millones de registros que guarda y vuelve a obtener desde un bucket de S3
#         Usa Spark distribuido
#         Optimiza lectura (Parquet + particiones)
#         Evita problemas de memoria


# ETL distribuido → almacenamiento cloud → formato optimizado

# PASO 1 — Setup (iniciar Spark)
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, rand, expr, row_number
from pyspark.sql.window import Window
import time
import logging
import os
# from dotenv import load_dotenv
# # Cargar variables de entorno desde el archivo .env
# load_dotenv()


# # Acceder a las variables de entorno
# server = os.getenv('server')
# TU_ACCESS_KEY = os.getenv('TU_ACCESS_KEY')
# TU_SECRET_KEY = os.getenv('TU_SECRET_KEY')

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("pipeline")


try:
    spark = SparkSession.builder \
        .appName("S3Pipeline") \
        .getOrCreate()

    logger.info("Spark inicializado correctamente")

except Exception as e:
    logger.error(f"Error inicializando Spark: {e}")
    raise

# PASO 2 — Generar dataset grande
def generar_datos(n=20_000_000):
    try:
        logger.info(f"Generando {n} registros...")

        df = spark.range(n)

        df = df.withColumn("product_id", (rand()*1000).cast("int")) \
               .withColumn("user_id", (rand()*100000).cast("int")) \
               .withColumn("amount", rand()*100) \
               .withColumn("timestamp", expr("current_timestamp()")) \
               .withColumn("year", expr("year(timestamp)")) \
               .withColumn("month", expr("month(timestamp)"))

        return df

    except Exception as e:
        logger.error(f"Error generando datos: {e}")
        raise

# PASO 3 — Guardar datos RAW (data lake) Guarda los datos sin procesar
def guardar_raw(df):
    try:
        logger.info("Guardando datos RAW...")

        df.write.mode("overwrite").parquet("s3a://mi-bucket-curso-data-engineer/raw/ventas/")

    except Exception as e:
        logger.error(f"Error guardando RAW: {e}")
        raise



# PASO 4 — Leer Datos desde el Bucket de S3
def leer_datos():
    try:
        logger.info("Leyendo datos...")

        return spark.read.parquet("s3a://mi-bucket-curso-data-engineer/raw/ventas/")

    except Exception as e:
        logger.error(f"Error leyendo datos: {e}")
        raise


# PASO 5 — Transformar datos
def transformar(df):
    try:
        logger.info("Transformando datos...")

        # Limpieza Eliminar nulos
        df = df.dropna()

        # Window Eliminar duplicados con window. Agrupa por usuario + producto. Se queda con el registro más reciente
        window = Window.partitionBy("user_id", "product_id") \
                       .orderBy(col("timestamp").desc())

        df = df.withColumn("row_num", row_number().over(window)) \
               .filter(col("row_num") == 1) \
               .drop("row_num")

        # Agregación. Ventas totales por mes y producto
        df = df.groupBy("year", "month", "product_id") \
               .agg(expr("sum(amount) as total_amount"))

        return df

    except Exception as e:
        logger.error(f"Error en transformación: {e}")
        raise



# PASO 6 — Escritura optimizada EN EL BUcket de S3
    # """
    #             Divide los datos así:
    #             year=2024/month=1/
    #             year=2024/month=2/
    # """
def escribir(df):
    try:
        logger.info("Escribiendo datos procesados...")

        df.write \
          .partitionBy("year", "month") \
          .mode("overwrite") \
          .parquet("s3a://mi-bucket-curso-data-engineer/processed/ventas/")

    except Exception as e:
        logger.error(f"Error escribiendo datos: {e}")
        raise


# PASO 7 — Pipeline completo
def run_pipeline():
    start = time.time()

    try:
        df = generar_datos()
        guardar_raw(df)

        df = leer_datos()
        df = transformar(df)
        escribir(df)

        end = time.time()
        logger.info(f"Tiempo total: {end - start:.2f} segundos")

    except Exception as e:
        logger.error(f"Pipeline falló: {e}")

run_pipeline()