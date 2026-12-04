# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Gold
# MAGIC Lê `silver.eventos` e publica duas tabelas. Rode após a Silver, usando
# MAGIC o mesmo `catalog`. Os parâmetros `inicio` e `fim` definem o período
# MAGIC de análise em datas inclusivas UTC.
# MAGIC
# MAGIC ## 1. Selecionar os eventos do recorte
# MAGIC
# MAGIC Inclua um evento quando ele tiver pelo menos uma observação no período.
# MAGIC Selecione a primeira observação **dentro** do intervalo. Um evento entra
# MAGIC uma vez por categoria do escopo que a NASA atribuiu a ele. Uma soma entre
# MAGIC categorias pode contar o mesmo evento mais de uma vez.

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

# MAGIC %md
# MAGIC ## 2. Criar as tabelas analíticas
# MAGIC
# MAGIC | Tabela | Pergunta e grão |
# MAGIC | --- | --- |
# MAGIC | `gold.eventos_por_mes` | Em quais meses se concentram as primeiras observações? Uma linha por categoria, mês e recorte. |
# MAGIC | `gold.encerramentos_por_categoria` | Quantos eventos têm encerramento informado e qual a mediana do intervalo em dias? Uma linha por categoria e recorte. |
# MAGIC
# MAGIC A mediana usa os eventos com encerramento válido e duração maior ou
# MAGIC igual a zero desde a primeira observação do recorte. Um encerramento
# MAGIC pode ocorrer depois da data `fim`. `com_duracao_valida` indica quantos
# MAGIC eventos contribuíram para a mediana.
# MAGIC
# MAGIC As tabelas retratam o último recorte executado. Rodar para outro período
# MAGIC substitui a Gold anterior.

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

# MAGIC %md
# MAGIC ## 3. Conferir a Gold com a Silver
# MAGIC
# MAGIC Por categoria, a soma dos meses e o total de encerramentos devem bater
# MAGIC com a população de eventos da Silver no recorte. Na tabela de
# MAGIC encerramentos, `com_encerramento + sem_encerramento` deve igualar
# MAGIC `eventos`. Se uma conferência falhar, compare as três contagens no
# MAGIC mesmo intervalo e verifique se os filtros e o grão continuam iguais.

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
