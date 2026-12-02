# Databricks notebook source
from pyspark.sql import functions as F

df_gold = spark.table("rotalog.silver.eventos_tratados")

print("total de eventos:", df_gold.count())

display(df_gold.limit(5))

# COMMAND ----------

display(
    df_gold.groupBy("tipo_evento")
    .count()
    .orderBy("tipo_evento")
)

# COMMAND ----------

df_gold = (
    df_gold
    .withColumn(
        "timestamp_evento",
        F.to_timestamp("timestamp_evento")
    )
    .withColumn(
        "prazo_entrega",
        F.to_date("prazo_entrega")
    )
)

df_gold.printSchema() 

# COMMAND ----------

from pyspark.sql.window import Window

janela = Window.partitionBy("pedido_id").orderBy(
    F.col("timestamp_evento").desc(),
    F.col("evento_id").desc()
)

df_pedidos = (
    df_gold
    .withColumn("ordem", F.row_number().over(janela))
    .filter(F.col("ordem") == 1)
    .drop("ordem")
)

print("total de pedidos", df_pedidos.count())

display(
    df_pedidos.groupBy("tipo_evento").count()
)

# COMMAND ----------

spark.conf.set("spark.sql.session.timeZone", "America/Sao_Paulo")

df_pedidos = df_pedidos.withColumn(
    "status_sla",
    F.when(
        (F.col("tipo_evento") == "ENTREGUE") &
        F.col("prazo_entrega").isNull(),
        "SEM_PRAZO"
    ).when(
        (F.col("tipo_evento") == "ENTREGUE") &
        (F.to_date("timestamp_evento") <= F.col("prazo_entrega")),
        "NO_PRAZO"
    ).when(
        F.col("tipo_evento") == "ENTREGUE",
        "FORA_DO_PRAZO"
    ).otherwise("NAO_ENTREGUE")
)

display(df_pedidos.groupBy("status_sla").count())

# COMMAND ----------

df_indicadores = (
    df_pedidos.groupBy("parceiro")
    .agg(
        F.count("*").alias("total_pedidos"),
        F.count(F.when(
            F.col("tipo_evento") == "ENTREGUE", 1
        )).alias("entregues"),
        F.count(F.when(
            F.col("status_sla") == "NO_PRAZO", 1
        )).alias("no_prazo"),
        F.count(F.when(
            F.col("status_sla") == "FORA_DO_PRAZO", 1
        )).alias("atrasados"),
        F.count(F.when(
            F.col("tipo_evento") == "DEVOLVIDO", 1
        )).alias("devolvidos")
    )
    .withColumn(
        "sla_percentual",
        F.when(
            (F.col("no_prazo") + F.col("atrasados")) > 0,
            F.round(
                F.col("no_prazo") /
                (F.col("no_prazo") + F.col("atrasados")) * 100, 2
            )
        )
    )
)

display(df_indicadores)

# COMMAND ----------

data_referencia = df_gold.agg(
    F.max(F.to_date("timestamp_evento"))
).first()[0]

df_pedidos = df_pedidos.withColumn(
    "atraso_em_aberto",
    F.when(
        (~F.col("tipo_evento").isin("ENTREGUE", "DEVOLVIDO")) &
        (F.col("prazo_entrega") < F.lit(data_referencia)),
        1
    ).otherwise(0)
)

df_atrasos = df_pedidos.groupBy("parceiro").agg(
    F.sum("atraso_em_aberto").alias("pedidos_atrasados")
)

print("Data de referencia:", data_referencia)

display(df_atrasos)

# COMMAND ----------

df_indicadores_final = (
    df_indicadores
    .join(
        df_atrasos,
        on="parceiro",
        how="left"
    )
    .withColumnRenamed(
        "pedidos_atrasados",
        "atrasados_em_aberto"
    )
)

display(df_indicadores_final)

# COMMAND ----------

spark.sql("CREATE SCHEMA IF NOT EXISTS rotalog.gold")

df_indicadores_final = df_indicadores_final.fillna(
    0, subset=["atrasados_em_aberto"]
)

df_indicadores_final.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("rotalog.gold.indicadores_parceiros")

print("Tabela Gold criada com sucesso")

# COMMAND ----------

df_validacao_gold = spark.table(
    "rotalog.gold.indicadores_parceiros"
)

print("Total de parceiros:", df_validacao_gold.count())

display(df_validacao_gold)

# COMMAND ----------

df_pedidos.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("rotalog.gold.situacao_atual_pedidos")

print("Tabela de situação atual criada com sucesso")

# COMMAND ----------

df_validacao_pedidos = spark.table(
    "rotalog.gold.situacao_atual_pedidos"
)

print("Total de pedidos:", df_validacao_pedidos.count())

display(df_validacao_pedidos.limit(10))

# COMMAND ----------

display(
    df_validacao_pedidos
    .select(
        "pedido_id",
        "parceiro",
        "tipo_evento",
        "timestamp_evento",
        "prazo_entrega",
        "status_sla"
    )
    .limit(10)
)

# COMMAND ----------

display(
    df_gold.groupBy("parceiro")
    .agg(
        F.count("*").alias("total_eventos"),
        F.count(
            F.when(F.col("prazo_entrega").isNull(), 1)
        ).alias("prazo_nulo"),
        F.count(
            F.when(F.col("valor_frete").isNull(), 1)
        ).alias("frete_nulo"),
        F.count(
            F.when(F.col("cidade_destino").isNull(), 1)
        ).alias("cidade_nula")
    )
)

# COMMAND ----------

df_original = spark.read \
    .option("recursiveFileLookup", "true") \
    .json(
        "/Volumes/rotalog/bronze/raw_files/extraidos/case_RotaLog/eventos/parceiro=via_sul/"
    )

df_original.printSchema()

# COMMAND ----------

# Diagnostico exploratorio: encontrei divergência de schema
# identificada nos arquivos originais da via sul
# Tratamento implementado na camada silver

display(
    df_original
    .filter(F.col("vlr_frete").isNotNull())
    .select("valor_frete", "vlr_frete")
    .limit(20)
)