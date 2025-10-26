from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
import logging

# Configurar logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("EducationStreaming")

def create_spark_session():
    return SparkSession.builder \
        .appName("EducacionColombiaRealTime") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.streaming.checkpointLocation", "/tmp/checkpoint_educacion") \
        .getOrCreate()

def main():
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    
    logger.info("=== INICIANDO SPARK STREAMING PARA DATOS EDUCATIVOS ===")
    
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
        # 1. LEER DATOS DE KAFKA
        kafka_df = spark \
            .readStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers", "localhost:9092") \
            .option("subscribe", "educacion_colombia_events") \
            .option("startingOffsets", "latest") \
            .load()
        
        logger.info("✅ Conexión a Kafka establecida")
        
        # 2. PARSEAR JSON
        parsed_df = kafka_df \
            .select(from_json(col("value").cast("string"), education_schema).alias("data")) \
            .select("data.*") \
            .withColumn("timestamp", to_timestamp(col("timestamp"))) \
            .withColumn("processing_time", current_timestamp())
        
        # 3. MÉTRICAS EN TIEMPO REAL POR MUNICIPIO
        municipio_metrics = parsed_df \
            .withWatermark("timestamp", "5 minutes") \
            .groupBy(
                window(col("timestamp"), "3 minutes", "1 minute"),
                col("municipio"),
                col("sector")
            ) \
            .agg(
                count("*").alias("total_eventos"),
                sum("matriculados").alias("total_matriculados"),
                avg("tasa_aprobacion").alias("tasa_aprobacion_promedio"),
                sum("docentes").alias("total_docentes")
            ) \
            .withColumn("relacion_docente_estudiante",
                       when(col("total_docentes") > 0,
                            col("total_matriculados") / col("total_docentes"))
                       .otherwise(0))
        
        # 4. ALERTAS DE INSTITUCIONES CRÍTICAS
        alertas_criticas = parsed_df \
            .filter(
                (col("tasa_aprobacion") < 70) | 
                (col("matriculados") / col("docentes") > 35)
            ) \
            .withColumn("problema",
                       when(col("tasa_aprobacion") < 70, "BAJA_APROBACION")
                       .when(col("matriculados") / col("docentes") > 35, "SOBRECARGA_DOCENTE")
                       .otherwise("OTRO"))
        
        # 5. ESTADÍSTICAS POR NIVEL EDUCATIVO
        nivel_stats = parsed_df \
            .withWatermark("timestamp", "5 minutes") \
            .groupBy(
                window(col("timestamp"), "3 minutes", "1 minute"),
                col("nivel_educativo")
            ) \
            .agg(
                countDistinct("institucion_id").alias("instituciones_monitoreadas"),
                sum("matriculados").alias("matriculados_totales"),
                avg("tasa_aprobacion").alias("tasa_aprobacion_promedio")
            )
        
        # 6. VISUALIZACIÓN EN CONSOLA
        console_query_municipio = municipio_metrics \
            .writeStream \
            .outputMode("update") \
            .format("console") \
            .option("truncate", "false") \
            .option("numRows", 10) \
            .start()
        
        console_query_alertas = alertas_criticas \
            .writeStream \
            .outputMode("update") \
            .format("console") \
            .option("truncate", "false") \
            .option("numRows", 5) \
            .start()
        
        logger.info("""
        ✅ SPARK STREAMING INICIADO CORRECTAMENTE
        🏫 Sistema: Monitoreo Educativo Colombia
        📊 Métricas: Municipios, Sectores, Niveles educativos
        🚨 Alertas: Instituciones críticas
        🌐 Monitoreo: http://localhost:4040
        🛑 Para detener: Ctrl + C
        """)
        
        # Esperar terminación
        console_query_municipio.awaitTermination()
        console_query_alertas.awaitTermination()
        
    except Exception as e:
        logger.error(f"❌ Error en Spark Streaming: {e}")
    finally:
        spark.stop()

if __name__ == "__main__":
    main()