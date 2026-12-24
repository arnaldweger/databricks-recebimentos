# Databricks notebook source
from pyspark.sql import functions as F

catalogo = "workspace"
projeto = "exercicio_recebimento"
tabela_silver = f"{catalogo}.{projeto}.silver_recebimentos"

# COMMAND ----------

df = spark.read.table(tabela_silver)

display(df)

# COMMAND ----------

resumo = df.agg(
    F.sum("total_valor").alias("total_geral"),
    F.round(F.avg("total_valor"), 2).alias("media_geral"),
    F.min("total_valor").alias("minimo_geral"),
    F.max("total_valor").alias("maximo_geral"),
)

display(resumo)

# COMMAND ----------

linha = resumo.first()

print(f"Total:  {linha['total_geral']}")
print(f"Média:  {linha['media_geral']}")
print(f"Mínimo: {linha['minimo_geral']}")
print(f"Máximo: {linha['maximo_geral']}")

# COMMAND ----------

com_mes = df.withColumn("mes", F.date_format("data_recebimento", "yyyy-MM"))
por_mes = com_mes.groupBy("mes").agg(F.sum("total_valor").alias("total_valor")).orderBy("mes")
display(por_mes)

# COMMAND ----------

por_fornecedor = df.groupBy("fornecedor").agg(
    F.count("*").alias("qtde_compras_fornecedor"),            # quantas linhas
    F.countDistinct("produto").alias("produto"),  # quantos valores diferentes
    F.sum("quantidade").alias("quantidade"),
    F.sum("total_valor").alias("total_valor"),
    F.round(F.avg("total_valor"), 2).alias("media_valor"),
    F.min("data_recebimento").alias("primeira"),
    F.max("data_recebimento").alias("ultima"),
)
display(por_fornecedor)

# COMMAND ----------

from pyspark.sql.window import Window

tudo = Window.partitionBy()
participacao_fornecedor = por_fornecedor.select("fornecedor", "total_valor").withColumn(
    "participacao_pct",
    F.round(100 * F.col("total_valor") / F.sum("total_valor").over(tudo), 2),
)
display(participacao_fornecedor)

# COMMAND ----------

por_produto = df.groupBy("produto").agg(
    F.count("*").alias("qtde_compras_produto"),            # quantas linhas
    #F.countDistinct("produto").alias("qtde_produto"),  # quantos valores diferentes
    F.sum("quantidade").alias("quantidade"),
    F.sum("total_valor").alias("total_valor"),
    F.round(F.avg("total_valor"), 2).alias("media_valor"),
    F.min("data_recebimento").alias("primeira"),
    F.max("data_recebimento").alias("ultima"),
)
display(por_produto)

# COMMAND ----------

tudo = Window.partitionBy()
participacao_item = por_produto.select('produto','quantidade', "total_valor").withColumn(
    "media_ponderada",
    F.round(F.col('total_valor') / F.col('quantidade'),2)
)

display(participacao_item)

# COMMAND ----------

por_mes.write.mode("overwrite").saveAsTable(f"{catalogo}.{projeto}.gold_recebimentos_mes")
participacao_fornecedor.write.mode("overwrite").saveAsTable(f"{catalogo}.{projeto}.gold_recebimentos_fornecedor")
participacao_item.write.mode("overwrite").saveAsTable(f"{catalogo}.{projeto}.gold_recebimentos_produto")
resumo.write.mode("overwrite").saveAsTable(f"{catalogo}.{projeto}.gold_resumo_geral")