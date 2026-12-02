# Databricks notebook source
from pyspark.sql import functions as F

df_bronze = spark.table("rotalog.bronze.eventos_raw")

print("total de registros:", df_bronze.count())

display(df_bronze.limit(5))

# COMMAND ----------

import json

amostra = df_bronze.select("evento_raw").first()[0]

evento = json.loads(amostra)

print(json.dumps(evento, indent=4, ensure_ascii=False))

# COMMAND ----------

from pyspark.sql.types import (
    StructType, StructField, StringType
)

schema = StructType([
    StructField("evento_id", StringType()),
    StructField("pedido_id", StringType()),
    StructField("parceiro", StringType()),
    StructField("tipo_evento", StringType()),
    StructField("timestamp_evento", StringType()),
    StructField("prazo_entrega", StringType()),
    StructField("cidade_destino", StringType()),
    StructField("valor_frete", StringType()),
    StructField("vlr_frete", StringType())
])

df_silver = (
    df_bronze
    .withColumn(
        "dados", F.from_json("evento_raw", schema)
    )
    .select(
        "arquivo_origem",
        "data_ingestao",
        "dados.*"
    )
    .withColumn(
        "valor_frete",
        F.coalesce(
            F.regexp_replace("valor_frete", ",", ".").cast("double"),
            F.regexp_replace("vlr_frete", ",", ".").cast("double")
        )
    )
    .drop("vlr_frete")
)

display(df_silver.limit(10))

# COMMAND ----------

print("total de registros:", df_silver.count())

print("eventos distintos:",
      df_silver.select("evento_id").distinct().count())

display(df_silver.select([
    F.count(F.when(F.col(c).isNull(), 1)).alias(c)
    for c in df_silver.columns
]))      

# COMMAND ----------

df_invalidos = df_silver.filter(
    F.col("evento_id").isNull() |
    F.col("pedido_id").isNull() |
    F.col("parceiro").isNull() |
    F.col("tipo_evento").isNull()
)

print("registros invalidos", df_invalidos.count())

display(df_invalidos)

# COMMAND ----------

df_duplicados = (
    df_silver
    .filter(F.col("evento_id").isNotNull())
    .groupBy("evento_id")
    .count()
    .filter(F.col("count") > 1)
)

print("ids duplicados", df_duplicados.count())

display(df_duplicados)

# COMMAND ----------

colunas_evento = [
    c for c in df_silver.columns
    if c not in ["arquivo_origem", "data_ingestao"]
]

df_conflitos = (
    df_silver
    .filter(F.col("evento_id").isNotNull())
    .groupBy("evento_id")
    .agg(
        F.countDistinct(
            F.struct(*colunas_evento)
        ).alias("versoes")
        )
    .filter(F.col("versoes") > 1
    )
)

print("eventos com divergencias", df_conflitos.count())

display(df_conflitos)

# COMMAND ----------

campos_obrigatorios = [
    "evento_id",
    "pedido_id",
    "parceiro",
    "tipo_evento",
    "timestamp_evento"
]


df_silver_limpo = (
    df_silver
    .dropna(subset=campos_obrigatorios)
    .dropDuplicates(["evento_id"])
)

print("total antes:", df_silver.count())
print("total depois:", df_silver_limpo.count())

display(df_silver_limpo.limit(10))

# COMMAND ----------

df_silver_limpo.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("rotalog.silver.eventos_tratados")

print("tabela silver criada com sucesso")    

# COMMAND ----------

df_validacao_silver = spark.table("rotalog.silver.eventos_tratados")

print("total de registros:", df_validacao_silver.count())

print("eventos distintos:",
      df_validacao_silver.select("evento_id").distinct().count())

df_validacao_silver.printSchema()

# COMMAND ----------

display(
    df_validacao_silver.groupBy("parceiro")
    .agg(
        F.count("*").alias("total_eventos"),
        F.count(
            F.when(F.col("valor_frete").isNull(), 1)
        ).alias("frete_nulo")
    )
)