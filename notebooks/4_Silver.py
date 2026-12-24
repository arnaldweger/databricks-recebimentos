# Databricks notebook source
from pyspark.sql import functions as F

catalogo = "workspace"                 # catálogo padrão da Free Edition
projeto = "exercicio_recebimento"     # a pasta (schema) deste trabalho
volume = "arquivos_brutos"             # onde os arquivos chegam
pasta_volume = f"/Volumes/{catalogo}/{projeto}/{volume}"
tabela_bronze = f"{catalogo}.{projeto}.bronze_recebimentos"
tabela_silver = f"{catalogo}.{projeto}.silver_recebimentos"

# COMMAND ----------

print(tabela_bronze)
print(tabela_silver)

# COMMAND ----------

df = spark.table(tabela_bronze)
display(df)

# COMMAND ----------

# 3. TRANSFORMAR: uma coluna por vez, uma linha por ideia

df = df.withColumn("fornecedor", F.upper(F.trim("fornecedor")))
df = df.withColumn("produto", F.upper(F.trim("produto")))
df = df.withColumn("id", F.expr("try_cast(id AS BIGINT)"))
df = df.withColumn("quantidade", F.expr("try_cast(quantidade AS INT)"))

df = df.withColumn(
    "quantidade", 
    F.when(F.col("quantidade") < 0, 
           F.lit(None)
           ).otherwise(F.col("quantidade"))
    )

df = df.withColumn("valor_unitario", F.regexp_replace("valor_unitario",",","."))
df = df.withColumn("valor_unitario", F.expr("try_cast(valor_unitario AS DECIMAL(10,2))"))

df = (
    df
    .withColumn("data_recebimento", F.trim("data_recebimento"))  # limpa espaços extras antes de testar
    .withColumn(
        "data_recebimento",
        F.coalesce( # escolhe o primeiro que funcionar
            F.try_to_timestamp("data_recebimento", F.lit("dd/MM/yyyy")), # tenta convertê-lo para um carimbo de data e hora
            F.try_to_timestamp("data_recebimento", F.lit("yyyy-MM-dd"))
        ).cast("date")) # limpa a hora
)

df = df.dropDuplicates(['id','data_recebimento','fornecedor','produto'])


# COMMAND ----------

display(df)

# COMMAND ----------

rejeitados = df.filter(F.col("quantidade").isNull() | F.col("valor_unitario").isNull() | F.col("data_recebimento").isNull())
aprovados = df.filter(F.col("quantidade").isNotNull() & F.col("valor_unitario").isNotNull() & F.col("data_recebimento").isNotNull())

display(rejeitados)
display(aprovados)

# COMMAND ----------

print("Total:     ", df.count())
print("Aprovadas: ", aprovados.count())
print("Rejeitadas:", rejeitados.count())
# Total = Aprovadas + Rejeitadas

# COMMAND ----------

aprovados = aprovados.drop('arquivo_origem', 'data_carga')

# COMMAND ----------

aprovados = (
    aprovados.withColumn(
        "total_valor",
        F.round(F.col('quantidade') * F.col('valor_unitario'), 2)
    )
)

# COMMAND ----------

display(aprovados)

# COMMAND ----------

aprovados.write.mode("overwrite").saveAsTable(tabela_silver)     
rejeitados.write.mode("overwrite").saveAsTable(f"{catalogo}.{projeto}.silver_rejeitados")