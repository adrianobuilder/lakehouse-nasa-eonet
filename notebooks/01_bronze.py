# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Bronze
# MAGIC Da NASA EONET à tabela Delta. Cada resposta mensal permanece em JSON no
# MAGIC volume `bronze.landing` e ocupa uma linha na Bronze. Os eventos continuam
# MAGIC dentro do array `events`. A Silver vai transformar esse array em linhas.
# MAGIC
# MAGIC O Job chama este notebook para `wildfires` (incêndios) e `severeStorms`
# MAGIC (tempestades). Os destinos são `bronze.wildfires_raw` e
# MAGIC `bronze.severestorms_raw`, no catálogo escolhido.
# MAGIC
# MAGIC ## 1. Configurar a execução
# MAGIC
# MAGIC | Parâmetro | Como usar |
# MAGIC | --- | --- |
# MAGIC | `catalog` | Catálogo de desenvolvimento. As três camadas devem usar o mesmo valor. |
# MAGIC | `inicio` e `fim` | Datas inclusivas em `AAAA-MM-DD`. O padrão cobre 2025. |
# MAGIC | `categoria` | Uma das duas categorias. Ela determina a tabela, a pasta de landing e o checkpoint. |
# MAGIC | `extrair` | `sim` consulta a API e grava novos arquivos. `nao` reutiliza a coleta mais recente das mesmas janelas. |
# MAGIC | `project_root` | Raiz com `src/eonet.py`. O bundle fornece esse caminho ao Job. |
# MAGIC
# MAGIC Para a primeira carga, execute o Job com `extrair=sim`. Para testar a
# MAGIC repetição, mantenha catálogo e datas e use `extrair=nao`.

# COMMAND ----------

from datetime import date
from pathlib import Path
import json
import re
import sys

from pyspark.sql import functions as F

dbutils.widgets.text("project_root", "")
dbutils.widgets.text("catalog", "eonet_dev")
dbutils.widgets.text("inicio", "2025-01-01")
dbutils.widgets.text("fim", "2025-12-31")
dbutils.widgets.dropdown("categoria", "wildfires", ["wildfires", "severeStorms"])
dbutils.widgets.dropdown("extrair", "sim", ["sim", "nao"])

root = dbutils.widgets.get("project_root")
if root:
    sys.path.insert(0, root)
else:
    sys.path.insert(0, str(Path.cwd().parent))

from src.eonet import CATEGORIES, collect_window, count_events, monthly_windows

catalog = dbutils.widgets.get("catalog")
if not re.fullmatch(r"[a-z][a-z0-9_]*", catalog):
    raise ValueError("Nome de catálogo inválido.")

categoria = dbutils.widgets.get("categoria")
modo = dbutils.widgets.get("extrair")
if categoria not in CATEGORIES or modo not in {"sim", "nao"}:
    raise ValueError("Categoria ou modo de extração inválido.")

inicio = date.fromisoformat(dbutils.widgets.get("inicio"))
fim = date.fromisoformat(dbutils.widgets.get("fim"))
janelas = list(monthly_windows(inicio, fim))
tabela = f"{catalog}.bronze.{categoria.lower()}_raw"
landing = Path(f"/Volumes/{catalog}/bronze/landing")
checkpoint = f"/Volumes/{catalog}/bronze/checkpoints/{categoria}"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Preparar os volumes e localizar as respostas
# MAGIC
# MAGIC `src/eonet.py` divide o intervalo em janelas mensais e valida o JSON antes
# MAGIC de gravar. Cada arquivo tem a data de coleta em UTC no nome. Esse valor
# MAGIC vira a versão do evento na Silver.
# MAGIC
# MAGIC Se o modo `nao` acusar uma janela sem snapshot, confira o catálogo e as
# MAGIC datas. Uma carga com datas diferentes pode gerar pastas diferentes para
# MAGIC o mesmo mês. Use `sim` para preencher a janela ausente.

# COMMAND ----------

spark.conf.set("spark.sql.session.timeZone", "UTC")
spark.sql(f"CREATE CATALOG IF NOT EXISTS {catalog}")
for camada in ("bronze", "silver", "gold"):
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{camada}")
for volume in ("landing", "checkpoints"):
    spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.bronze.{volume}")

esperado = {}
for primeiro, ultimo in janelas:
    if modo == "sim":
        arquivo, contagem = collect_window(landing, categoria, primeiro, ultimo)
    else:
        pasta = landing / categoria / f"janela={primeiro}_{ultimo}"
        arquivos = sorted(pasta.glob("*.json"))
        if not arquivos:
            raise FileNotFoundError(f"Janela sem snapshot na landing: {pasta}")
        arquivo = arquivos[-1]
        contagem = count_events(arquivo.read_bytes())
    esperado[arquivo.name] = contagem

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Carregar os arquivos novos com Auto Loader
# MAGIC
# MAGIC O checkpoint guarda quais arquivos já foram lidos. Ele é próprio de cada
# MAGIC categoria e deve acompanhar a tabela em reexecuções. O gatilho
# MAGIC `availableNow` processa os arquivos disponíveis e encerra a tarefa.
# MAGIC
# MAGIC A Bronze guarda o JSON inteiro em `payload` e a linhagem em
# MAGIC `_source_file`. A conferência compara a contagem de eventos por arquivo
# MAGIC com a landing. Na repetição do mesmo lote, espere `arquivos_novos=0`.

# COMMAND ----------

linhas_antes = spark.table(tabela).count() if spark.catalog.tableExists(tabela) else 0
stream = (
    spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "binaryFile")
    .option("pathGlobFilter", "*.json")
    .load(str(landing / categoria))
    .select(
        F.col("content").cast("string").alias("payload"),
        F.col("path").alias("_source_file"),
        F.col("length").alias("bytes"),
        F.current_timestamp().alias("_ingested_at"),
    )
    .withColumn("snapshot", F.regexp_extract("_source_file", r"([^/]+)\.json$", 1))
    .withColumn(
        "coletado_em",
        F.to_timestamp("snapshot", "yyyyMMdd'T'HHmmssSSSSSS'Z'"),
    )
    .withColumn("inicio_janela", F.to_date(F.regexp_extract("_source_file", r"janela=(\d{4}-\d{2}-\d{2})_", 1)))
    .withColumn("fim_janela", F.to_date(F.regexp_extract("_source_file", r"_(\d{4}-\d{2}-\d{2})/", 1)))
    .withColumn("eventos_recebidos", F.json_array_length(F.get_json_object("payload", "$.events")))
    .writeStream.option("checkpointLocation", checkpoint)
    .trigger(availableNow=True)
    .toTable(tabela)
)
stream.awaitTermination()

bronze = spark.table(tabela)
selecionados = (
    bronze.withColumn("arquivo", F.concat(F.col("snapshot"), F.lit(".json")))
    .where(F.col("arquivo").isin(*esperado))
    .select("arquivo", "inicio_janela", "fim_janela", "coletado_em", "eventos_recebidos")
    .collect()
)
obtido = {row.arquivo: row.eventos_recebidos for row in selecionados}
if len(selecionados) != len(esperado) or obtido != esperado:
    raise ValueError("A contagem por arquivo na Bronze diverge da landing.")
if any(None in (row.inicio_janela, row.fim_janela, row.coletado_em) for row in selecionados):
    raise ValueError("Uma resposta na Bronze está sem data de coleta ou sem janela.")

resultado = {
    "categoria": categoria, "modo": modo, "janelas": len(esperado),
    "eventos_api_landing": sum(esperado.values()), "eventos_bronze": sum(obtido.values()),
    "arquivos_novos": bronze.count() - linhas_antes,
    "contagens_mensais": {str(row.inicio_janela): row.eventos_recebidos for row in selecionados},
}
print(json.dumps(resultado, sort_keys=True))
dbutils.notebook.exit(json.dumps(resultado, sort_keys=True))
