# Databricks notebook source
catalogo = "workspace"                 # catálogo padrão da Free Edition
projeto = "exercicio_recebimento"     # a pasta (schema) deste trabalho
volume = "arquivos_brutos"             # onde os arquivos chegam
pasta_volume = f"/Volumes/{catalogo}/{projeto}/{volume}"
tabela_bronze = f"{catalogo}.{projeto}.bronze_recebimentos"

# COMMAND ----------

df = (spark.read
       .format("csv")
       .option("sep", ";")
       .option("encoding", "ascii")
       .option("header", "true")
       .option("inferSchema", "true")
       .load(f"{pasta_volume}/*.csv")
)

display(df)

# COMMAND ----------

from pyspark.sql import functions as F

# Ver os nomes das colunas e os tipos atuais (schema)
df.printSchema()

# Ver resumo estatístico e contagem de valores
display(df.summary())

# Contar quantas linhas existem no total
print("Total de linhas:", df.count())

# Contar quantos valores NULOS existem em cada coluna
nulos_por_coluna = df.select([
    F.count(F.when(F.col(c).isNull(), c)).alias(c) for c in df.columns
])

display(nulos_por_coluna)

# COMMAND ----------

# 3. TRANSFORMAR: na Bronze, só anota de onde e quando veio
from pyspark.sql import functions as F

df = df.select("*", F.col("_metadata.file_name").alias("arquivo_origem"))
df = df.withColumn("data_carga", F.current_timestamp())

# COMMAND ----------

df.write.format("delta").mode("overwrite").saveAsTable(tabela_bronze)