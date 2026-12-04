# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Gold
# MAGIC Frequência de eventos no recorte e duração até o encerramento informado.
# MAGIC Um evento participa uma vez de cada categoria atribuída no escopo.

# COMMAND ----------

from datetime import date
import json
import re

from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "eonet_dev")
dbutils.widgets.text("inicio", "2025-01-01")
dbutils.widgets.text("fim", "2025-12-31")

catalog = dbutils.widgets.get("catalog")
if not re.fullmatch(r"[a-z][a-z0-9_]*", catalog):
    raise ValueError("Nome de catálogo inválido.")
inicio = date.fromisoformat(dbutils.widgets.get("inicio"))
fim = date.fromisoformat(dbutils.widgets.get("fim"))
if inicio > fim:
    raise ValueError("Janela Gold invertida.")
spark.conf.set("spark.sql.session.timeZone", "UTC")

silver = spark.table(f"{catalog}.silver.eventos")
observacoes_no_periodo = F.filter("observacoes_utc", lambda ts: F.to_date(ts).between(inicio, fim))
populacao = (
    silver.withColumn("primeira_no_periodo", F.array_min(observacoes_no_periodo))
    .where(F.col("primeira_no_periodo").isNotNull())
    .withColumn("categoria", F.explode("categorias"))
    .where(F.col("categoria").isin("wildfires", "severeStorms"))
    .withColumn("inicio_recorte", F.lit(inicio))
    .withColumn("fim_recorte", F.lit(fim))
)
populacao.createOrReplaceTempView("eonet_populacao_gold")

# COMMAND ----------

mensal = f"{catalog}.gold.eventos_por_mes"
encerramentos = f"{catalog}.gold.encerramentos_por_categoria"
spark.sql(f"""
CREATE OR REPLACE TABLE {mensal}
USING DELTA
COMMENT 'Eventos EONET por categoria e mês da primeira observação disponível no recorte'
AS SELECT inicio_recorte, fim_recorte, categoria,
          trunc(to_date(primeira_no_periodo), 'MM') AS mes,
          count(*) AS eventos
FROM eonet_populacao_gold
GROUP BY inicio_recorte, fim_recorte, categoria, trunc(to_date(primeira_no_periodo), 'MM')
""")
spark.sql(f"""
CREATE OR REPLACE TABLE {encerramentos}
USING DELTA
COMMENT 'Encerramentos informados e mediana da duração em dias para intervalos válidos'
AS WITH duracoes AS (
    SELECT inicio_recorte, fim_recorte, categoria, encerramento_informado,
           CASE WHEN NOT encerramento_invalido AND encerrado_em >= primeira_no_periodo
                THEN timestampdiff(SECOND, primeira_no_periodo, encerrado_em) / 86400.0
           END AS dias
    FROM eonet_populacao_gold
)
SELECT inicio_recorte, fim_recorte, categoria,
       count(*) AS eventos,
       count_if(encerramento_informado) AS com_encerramento,
       count_if(NOT encerramento_informado) AS sem_encerramento,
       count(dias) AS com_duracao_valida,
       round(median(dias), 2) AS mediana_dias
FROM duracoes
GROUP BY inicio_recorte, fim_recorte, categoria
""")

# COMMAND ----------

esperado = {row.categoria: row["count"] for row in populacao.groupBy("categoria").count().collect()}
por_mes = {row.categoria: row.total for row in spark.table(mensal).groupBy("categoria")
           .agg(F.sum("eventos").alias("total")).collect()}
por_encerramento = {row.categoria: row.asDict() for row in spark.table(encerramentos).collect()}
if esperado != por_mes or esperado != {k: v["eventos"] for k, v in por_encerramento.items()}:
    raise ValueError("Os totais Gold divergem da Silver no grão evento por categoria.")
for row in por_encerramento.values():
    if row["com_encerramento"] + row["sem_encerramento"] != row["eventos"]:
        raise ValueError("A classificação de encerramentos diverge do total.")
    if row["com_duracao_valida"] > row["com_encerramento"]:
        raise ValueError("A população de duração excede os encerramentos informados.")

resultado = {
    "recorte": [str(inicio), str(fim)],
    "silver_por_categoria": esperado,
    "gold_mensal_por_categoria": por_mes,
    "gold_encerramentos": por_encerramento,
}
print(json.dumps(resultado, default=str, sort_keys=True))
dbutils.notebook.exit(json.dumps(resultado, default=str, sort_keys=True))
