# Databricks notebook source
# MAGIC %md
# MAGIC # Explore "case_RotaLog_dados.zip"
# MAGIC
# MAGIC Generated for a selected file in Catalog Explorer. This notebook shows how to do the following: - viewing file metadata - parsing documents with ai_parse_document - analyzing images with ai_query

# COMMAND ----------

from pathlib import Path
import zipfile

BASE_PATH = Path("/Volumes/rotalog/bronze/raw_files")
ZIP_PATH = BASE_PATH / "case_RotaLog_dados.zip"

print("Arquivo encontrado:", ZIP_PATH.exists())

# COMMAND ----------

EXTRACT_PATH = BASE_PATH / "extraidos"
with zipfile.ZipFile(ZIP_PATH, "r") as arquivo:
    arquivo.extractall(EXTRACT_PATH)

arquivos = list(EXTRACT_PATH.rglob("*.jsonl"))  
print("total de arquivos JSONL:", len(arquivos))  

# COMMAND ----------

from pyspark.sql import functions as F

df_bronze = (
    spark.read
    .option("recursiveFileLookup", "true")
    .option("pathGlobFilter", "*.jsonl")
    .text(str(EXTRACT_PATH))
    .select(
        F.col("value").alias("evento_raw"),
        F.col("_metadata.file_path").alias("arquivo_origem"),
        F.current_timestamp().alias("data_ingestao")
    )
)

display(df_bronze.limit(10))

# COMMAND ----------

df_bronze.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("rotalog.bronze.eventos_raw")

print("tabela bronze criada com sucesso")    

# COMMAND ----------

df_validacao = spark.table("rotalog.bronze.eventos_raw")

print("total de registros:", df_validacao.count())

print("total de arquivos:", 
      df_validacao.select("arquivo_origem").distinct().count())