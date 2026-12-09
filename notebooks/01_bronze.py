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
# MAGIC | `extrair` | `incremental` consulta janelas ausentes e do mês corrente UTC. `sim` reconsulta o recorte e `nao` reutiliza a landing. |
# MAGIC | `project_root` | Raiz com `src/eonet.py`. O bundle fornece esse caminho ao Job. |
# MAGIC
# MAGIC Execute o provisionamento antes da Bronze. A primeira carga preenche
# MAGIC as janelas ausentes. Mantenha o mesmo recorte e use `extrair=nao`
# MAGIC para testar a repetição sem chamadas à API.

# COMMAND ----------

from datetime import date, datetime, timezone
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
dbutils.widgets.dropdown("extrair", "incremental", ["incremental", "sim", "nao"])

root = dbutils.widgets.get("project_root")
if root:
    sys.path.insert(0, root)
else:
    sys.path.insert(0, str(Path.cwd().parent))

from src.eonet import CATEGORIES, count_events, monthly_windows, refresh_windows

catalog = dbutils.widgets.get("catalog")
if not re.fullmatch(r"[a-z][a-z0-9_]*", catalog):
    raise ValueError("Nome de catálogo inválido.")

categoria = dbutils.widgets.get("categoria")
modo = dbutils.widgets.get("extrair")
if categoria not in CATEGORIES:
    raise ValueError("Categoria inválida.")

inicio = date.fromisoformat(dbutils.widgets.get("inicio"))
fim = date.fromisoformat(dbutils.widgets.get("fim"))
hoje = datetime.now(timezone.utc).date()
janelas = [(primeiro, ultimo) for primeiro, ultimo in monthly_windows(inicio, fim) if primeiro <= hoje]
if not janelas:
    raise ValueError("O recorte começa depois da data atual em UTC.")
tabela = f"{catalog}.bronze.{categoria.lower()}_raw"
landing = Path(f"/Volumes/{catalog}/bronze/landing")
checkpoint = f"/Volumes/{catalog}/bronze/checkpoints/{categoria}"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Buscar as janelas que precisam de atualização
# MAGIC
# MAGIC `src/eonet.py` reaproveita o snapshot mais recente da mesma janela
# MAGIC quando o JSON da API permanece igual. Um snapshot novo preserva
# MAGIC os bytes originais e registra a data de coleta em UTC no nome.
# MAGIC
# MAGIC Se o modo `nao` acusar uma janela sem snapshot, confira o catálogo e as
# MAGIC datas. Uma carga com datas diferentes pode gerar pastas diferentes para
# MAGIC o mesmo mês. Use `sim` para preencher a janela ausente.

# COMMAND ----------

spark.conf.set("spark.sql.session.timeZone", "UTC")
consultadas, gravados = refresh_windows(landing, categoria, janelas, modo, hoje)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Carregar os arquivos novos com Auto Loader
# MAGIC
# MAGIC O checkpoint guarda quais arquivos já foram lidos. Ele é próprio de cada
# MAGIC categoria e deve acompanhar a tabela em reexecuções. O gatilho
# MAGIC `availableNow` processa os arquivos disponíveis e encerra a tarefa.
# MAGIC
# MAGIC A Bronze guarda o JSON inteiro em `payload` e a linhagem em
# MAGIC `_source_file`. O Change Data Feed delimita os arquivos inseridos
# MAGIC neste run, inclusive os que ficaram na landing após uma falha anterior.
# MAGIC A conferência compara apenas esses arquivos com a landing.

# COMMAND ----------

versao_antes = spark.sql(f"DESCRIBE HISTORY {tabela} LIMIT 1").first().version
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
    .writeStream.format("delta").option("checkpointLocation", checkpoint)
    .trigger(availableNow=True)
    .toTable(tabela)
)
stream.awaitTermination()

versao_depois = spark.sql(f"DESCRIBE HISTORY {tabela} LIMIT 1").first().version
inseridos = []
if versao_depois > versao_antes:
    inseridos = spark.sql(f"""
        SELECT snapshot, inicio_janela, fim_janela, coletado_em, eventos_recebidos, _change_type
        FROM table_changes('{tabela}', {versao_antes + 1}, {versao_depois})
    """).collect()

conferidos = set()
total = 0
for row in inseridos:
    if row["_change_type"] != "insert" or None in (row.inicio_janela, row.fim_janela, row.coletado_em):
        raise ValueError("Mudança inesperada ou resposta sem janela e data de coleta na Bronze.")
    arquivo = landing / categoria / f"janela={row.inicio_janela}_{row.fim_janela}" / f"{row.snapshot}.json"
    if arquivo in conferidos or count_events(arquivo.read_bytes()) != row.eventos_recebidos:
        raise ValueError(f"Arquivo duplicado ou contagem divergente da landing: {arquivo.name}")
    conferidos.add(arquivo)
    total += row.eventos_recebidos

if not gravados <= conferidos:
    raise ValueError("Há snapshots gravados neste run que não chegaram à Bronze.")

resultado = {
    "categoria": categoria, "modo": modo, "janelas": len(janelas),
    "janelas_consultadas": len(consultadas), "contagens_consultadas": consultadas,
    "snapshots_gravados": len(gravados), "arquivos_novos": len(conferidos),
    "eventos_bronze_novos": total,
}
print(json.dumps(resultado, sort_keys=True))
dbutils.notebook.exit(json.dumps(resultado, sort_keys=True))
