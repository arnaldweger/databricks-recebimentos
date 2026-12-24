# Databricks notebook source
catalogo = "workspace"                 # catálogo padrão da Free Edition
projeto = "exercicio_recebimento"     # a pasta (schema) deste trabalho
volume = "arquivos_brutos"             # onde os arquivos chegam
pasta_volume = f"/Volumes/{catalogo}/{projeto}/{volume}"


# COMMAND ----------

# Primeiro temos que criar o Schema onde vai ficar os arquivos
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalogo}.{projeto}")

# Segundo criamos o Volume onde vai guardar os dados sem tratamento
spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalogo}.{projeto}.{volume}")


# COMMAND ----------

# Verificando o caminho do volume se foi criado
print(pasta_volume)

# COMMAND ----------

display(spark.sql(f"SHOW SCHEMAS IN {catalogo}"))
display(spark.sql(f"SHOW VOLUMES IN {catalogo}.{projeto}"))