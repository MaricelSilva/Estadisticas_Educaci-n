
################################################################
# OPERACIONES DE LIMPIEZA, TRANSFORMACIÓN Y EDA - RESUMEN EJECUTABLE
################################################################

# 1. CARGA DATOS ORIGINALES
df_education = spark.read \
    .schema(schema) \
    .option("header", "true") \
    .option("delimiter", ",") \
    .csv("hdfs:///datasets/educacion/*.csv")

print("=== 1. CARGA DE DATOS ORIGINALES ===")
print(f"Registros originales: {df_education.count()}")

# 2. LIMPIEZA DE DATOS
df_cleaned = df_education \
    .filter(col("matricula_total").isNotNull()) \
    .filter(col("matricula_total") > 0) \
    .filter(col("departamento").isNotNull()) \
    .dropDuplicates(["año", "codigo_dane", "nivel_educativo", "grado"])

print("=== 2. LIMPIEZA DE DATOS ===")
print(f"Registros después de limpieza: {df_cleaned.count()}")

# 3. TRANSFORMACIÓN DE DATOS
df_processed = df_cleaned \
    .withColumn("region", 
                when(col("departamento").isin("BOGOTÁ", "CUNDINAMARCA"), "Centro")
                .otherwise("Otras Regiones")) \
    .withColumn("relacion_alumno_docente", 
                round(col("matricula_total") / col("docentes"), 2)) \
    .withColumn("porcentaje_mujeres", 
                round((col("matricula_mujeres") / col("matricula_total")) * 100, 2))

print("=== 3. TRANSFORMACIÓN DE DATOS ===")
print("Columnas transformadas: region, relacion_alumno_docente, porcentaje_mujeres")

# 4. ANÁLISIS EXPLORATORIO (EDA)
print("=== 4. ANÁLISIS EXPLORATORIO (EDA) ===")

# EDA 1: Resumen general
print("● EDA 1 - Resumen por nivel educativo:")
df_processed.groupBy("nivel_educativo").agg(
    sum("matricula_total").alias("total_matriculas"),
    avg("porcentaje_mujeres").alias("%_mujeres_promedio")
).show()

# EDA 2: Análisis temporal  
print("● EDA 2 - Evolución anual:")
df_processed.groupBy("año").agg(
    sum("matricula_total").alias("matricula_anual")
).orderBy("año").show()

# EDA 3: Análisis geográfico
print("● EDA 3 - Top departamentos:")
df_processed.groupBy("departamento").agg(
    sum("matricula_total").alias("total_matricula")
).orderBy(desc("total_matricula")).limit(5).show()

print("=== EDA COMPLETADO ===")