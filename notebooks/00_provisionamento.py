# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Provisionamento
# MAGIC Prepara o catálogo, os volumes e os destinos Bronze antes das duas
# MAGIC ingestões. Em catálogos já carregados, habilita o Change Data Feed
# MAGIC sem substituir tabelas, arquivos ou checkpoints existentes.

# COMMAND ----------

import re

dbutils.widgets.text("catalog", "eonet_dev")
catalog = dbutils.widgets.get("catalog")
if not re.fullmatch(r"[a-z][a-z0-9_]*", catalog):
    raise ValueError("Nome de catálogo inválido.")

if not spark.sql(f"SHOW CATALOGS LIKE '{catalog}'").take(1):
    spark.sql(f"CREATE CATALOG IF NOT EXISTS {catalog}")
for camada in ("bronze", "silver", "gold"):
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{camada}")
for volume in ("landing", "checkpoints"):
    spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.bronze.{volume}")

for nome in ("wildfires_raw", "severestorms_raw"):
    tabela = f"{catalog}.bronze.{nome}"
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {tabela} (
            payload STRING,
            _source_file STRING,
            bytes BIGINT,
            _ingested_at TIMESTAMP,
            snapshot STRING,
            coletado_em TIMESTAMP,
            inicio_janela DATE,
            fim_janela DATE,
            eventos_recebidos INT
        ) USING DELTA
        COMMENT 'Resposta bruta mensal da NASA EONET com linhagem da landing'
        TBLPROPERTIES (delta.enableChangeDataFeed = true, delta.appendOnly = true)
    """)
    propriedades = spark.sql(f"DESCRIBE DETAIL {tabela}").first().properties
    if propriedades.get("delta.enableChangeDataFeed") != "true" or propriedades.get("delta.appendOnly") != "true":
        spark.sql(f"ALTER TABLE {tabela} SET TBLPROPERTIES (delta.enableChangeDataFeed = true, delta.appendOnly = true)")

print(f"Estrutura e Change Data Feed prontos em {catalog}.")
