from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
import logging
import sys

# Configurar logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')
logger = logging.getLogger("EducationStreaming")

def create_spark_session():
    """Crear sesión de Spark con todas las configuraciones necesarias"""
    return SparkSession.builder \
        .appName("EducacionColombiaRealTime") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.streaming.checkpointLocation", "/tmp/checkpoint_educacion") \
        .config("spark.streaming.stopGracefullyOnShutdown", "true") \
        .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true") \
        .config("spark.hadoop.fs.defaultFS", "file:///") \
        .getOrCreate()

def main():
    # Inicializar Spark Session
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    
    logger.info("=== INICIANDO SPARK STREAMING PARA DATOS EDUCATIVOS ===")
    logger.info("Versión de Spark: %s", spark.version)
    
    # Esquema para datos educativos
    education_schema = StructType([
        StructField("institucion_id", StringType()),
        StructField("municipio", StringType()),
        StructField("sector", StringType()),
        StructField("nivel_educativo", StringType()),
        StructField("matriculados", IntegerType()),
        StructField("aprobados", IntegerType()),
        StructField("tasa_aprobacion", FloatType()),
        StructField("docentes", IntegerType()),
        StructField("aulas", IntegerType()),
        StructField("timestamp", StringType()),
        StructField("event_type", StringType())
    ])
    
    try:
        logger.info("Conectando a Kafka...")
        
        # 1. LEER DATOS DE KAFKA
        kafka_df = spark \
            .readStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers", "localhost:9092") \
            .option("subscribe", "educacion_colombia_events") \
            .option("startingOffsets", "latest") \
            .option("failOnDataLoss", "false") \
            .load()
        
        logger.info("✅ Conexión a Kafka establecida")
        
        # 2. CONTAR MENSAJES RECIBIDOS (para prueba simple)
        count_df = kafka_df \
            .selectExpr("CAST(value AS STRING)") \
            .groupBy() \
            .count()
        
        # 3. MOSTRAR CONTEO EN CONSOLA
        console_query = count_df \
            .writeStream \
            .outputMode("complete") \
            .format("console") \
            .option("truncate", "false") \
            .start()
        
        logger.info("""
        ✅ SPARK STREAMING INICIADO CORRECTAMENTE
        📊 Monitoreando topic: educacion_colombia_events
        🔢 Contando mensajes recibidos
        🌐 Interfaz web: http://localhost:4040
        🛑 Para detener: Ctrl + C
        """)
        
        # Esperar terminación
        console_query.awaitTermination()
        
    except Exception as e:
        logger.error("❌ Error en Spark Streaming: %s", str(e))
        logger.info("💡 Soluciones posibles:")
        logger.info("   1. Verificar que Kafka esté ejecutándose: ./iniciar_kafka.sh")
        logger.info("   2. Verificar que el topic exista")
        logger.info("   3. Ejecutar con: spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 tarea3.py")
        
        # Mostrar información de diagnóstico
        try:
            import subprocess
            result = subprocess.run(["ps", "aux"], capture_output=True, text=True)
            kafka_processes = [line for line in result.stdout.split('\n') if 'kafka' in line.lower()]
            if kafka_processes:
                logger.info("📋 Procesos de Kafka encontrados:")
                for process in kafka_processes[:3]:
                    logger.info("   %s", process.split()[1] if len(process.split()) > 1 else process)
            else:
                logger.info("📋 No se encontraron procesos de Kafka")
        except Exception as diag_error:
            logger.info("📋 No se pudo obtener diagnóstico: %s", diag_error)
            
    finally:
        spark.stop()
        logger.info("Spark session cerrada")

if __name__ == "__main__":
    main()