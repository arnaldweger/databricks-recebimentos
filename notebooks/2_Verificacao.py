# Databricks notebook source
catalogo = "workspace"                 # catálogo padrão da Free Edition
projeto = "exercicio_recebimento"     # a pasta (schema) deste trabalho
volume = "arquivos_brutos"             # onde os arquivos chegam
pasta_volume = f"/Volumes/{catalogo}/{projeto}/{volume}"

# COMMAND ----------

display(dbutils.fs.ls(pasta_volume))

# COMMAND ----------

from charset_normalizer import from_bytes

with open(f"{pasta_volume}/recebimentos1.csv", "rb") as f:
    encoding = from_bytes(f.read(100_000)).best().encoding

print(encoding)

# COMMAND ----------

print(dbutils.fs.head(f"{pasta_volume}/recebimentos1.csv", 500))

# COMMAND ----------

print(dbutils.fs.head(f"{pasta_volume}/recebimentos2.csv", 500))