# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Silver
# MAGIC Consolida uma linha por ID da NASA EONET. A primeira execução
# MAGIC lê a versão atual das duas Bronze. Depois, a Silver lê apenas os
# MAGIC inserts do Change Data Feed posteriores a `silver.progresso_bronze`.
# MAGIC
# MAGIC O Job executa esta tarefa após as duas Bronze. No uso manual, leia
# MAGIC o mesmo catálogo e evite execuções simultâneas sobre ele.

# COMMAND ----------

from pathlib import Path
import json
import re
import sys

from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "eonet_dev")
dbutils.widgets.text("project_root", "")
catalog = dbutils.widgets.get("catalog")
if not re.fullmatch(r"[a-z][a-z0-9_]*", catalog):
    raise ValueError("Nome de catálogo inválido.")

root = dbutils.widgets.get("project_root")
sys.path.insert(0, root or str(Path.cwd().parent))
from src.silver import REGRAS, aplicar_regras, contar_qualidade, normalizar_eventos, selecionar_versoes

spark.conf.set("spark.sql.session.timeZone", "UTC")
target = f"{catalog}.silver.eventos"
progresso = f"{catalog}.silver.progresso_bronze"
tabelas = [f"{catalog}.bronze.{nome}" for nome in ("wildfires_raw", "severestorms_raw")]

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Declarar o contrato e delimitar as leituras
# MAGIC Cada posição guarda a identidade da tabela Bronze, a identidade da
# MAGIC Silver e a última versão aplicada. A leitura se limita a uma versão
# MAGIC final fixa por fonte. Se uma tabela for recriada ou o histórico
# MAGIC necessário expirar, a execução falha para permitir recuperação.

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {progresso} (
    tabela STRING NOT NULL COMMENT 'Nome completo da Bronze acompanhada',
    tabela_id STRING NOT NULL COMMENT 'Identidade Delta da Bronze',
    alvo_id STRING NOT NULL COMMENT 'Identidade Delta da Silver alimentada',
    versao BIGINT NOT NULL COMMENT 'Última versão Bronze aplicada com sucesso'
) USING DELTA
COMMENT 'Progresso do Change Data Feed das tabelas Bronze'
""")
posicoes = spark.table(progresso).collect()
anteriores = {row.tabela: row for row in posicoes}
if len(anteriores) != len(posicoes) or (anteriores and set(anteriores) != set(tabelas)):
    raise ValueError("O progresso salvo não corresponde às duas tabelas Bronze.")
if anteriores and not spark.catalog.tableExists(target):
    raise ValueError("A Silver foi removida com progresso salvo. Reconstrua o pipeline em outro catálogo.")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {target} (
    id STRING NOT NULL COMMENT 'Identificador único do evento na NASA EONET',
    titulo STRING COMMENT 'Título no catálogo',
    categorias ARRAY<STRING> NOT NULL COMMENT 'Categorias registradas pela NASA',
    fontes ARRAY<STRING> COMMENT 'Identificadores das fontes citadas pela EONET',
    observacoes_utc ARRAY<TIMESTAMP> NOT NULL COMMENT 'Datas válidas e distintas das geometrias do evento em UTC',
    primeira_observacao TIMESTAMP NOT NULL COMMENT 'Primeira observação disponível na resposta da EONET',
    encerrado_em TIMESTAMP COMMENT 'Encerramento informado pela EONET, convertido para UTC',
    encerramento_informado BOOLEAN NOT NULL COMMENT 'A API informou um valor para encerramento',
    encerramento_invalido BOOLEAN NOT NULL COMMENT 'Encerramento malformado ou anterior à primeira observação',
    coletado_em TIMESTAMP NOT NULL COMMENT 'Versão de coleta UTC extraída do nome do snapshot',
    arquivo_origem STRING NOT NULL COMMENT 'Resposta bruta usada para a versão vigente',
    hash_conteudo STRING NOT NULL COMMENT 'SHA-256 dos campos da fonte normalizados'
)
USING DELTA
COMMENT 'Eventos do catálogo NASA EONET no grão de uma linha por ID'
""")

alvo_id = spark.sql(f"DESCRIBE DETAIL {target}").first().id
if any(posicao.alvo_id != alvo_id for posicao in anteriores.values()):
    raise ValueError("A identidade Delta da Silver mudou. Revise o progresso antes de continuar.")

# COMMAND ----------

def ler_lote_bronze(tabela, anterior):
    tabela_id = spark.sql(f"DESCRIBE DETAIL {tabela}").first().id
    fim = spark.sql(f"DESCRIBE HISTORY {tabela} LIMIT 1").first().version
    if anterior is None:
        lote = spark.sql(f"SELECT * FROM {tabela} VERSION AS OF {fim}")
        return lote, (tabela, tabela_id, alvo_id, fim)

    if anterior.tabela_id != tabela_id or anterior.versao > fim:
        raise ValueError(f"A tabela ou o histórico Bronze mudou: {tabela}")
    if anterior.versao == fim:
        return None, None

    lote = spark.sql(f"SELECT * FROM table_changes('{tabela}', {anterior.versao + 1}, {fim})")
    if lote.where("_change_type <> 'insert'").limit(1).count():
        raise ValueError(f"A Bronze contém operação diferente de append: {tabela}")
    return lote.drop("_change_type", "_commit_version", "_commit_timestamp"), (tabela, tabela_id, alvo_id, fim)


lotes = []
avancos = []
for tabela in tabelas:
    lote, avanco = ler_lote_bronze(tabela, anteriores.get(tabela))
    if avanco is not None:
        lotes.append(lote.select("payload", "_source_file", "coletado_em", "eventos_recebidos"))
        avancos.append(avanco)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Aplicar qualidade e escolher uma versão por ID
# MAGIC
# MAGIC | Regra | Tratamento |
# MAGIC | --- | --- |
# MAGIC | ID ausente ou vazio | Rejeita a ocorrência. |
# MAGIC | Nenhuma data de observação válida | Rejeita a ocorrência. |
# MAGIC | Nenhum identificador de categoria | Rejeita a ocorrência. |
# MAGIC | Encerramento ilegível ou anterior à primeira observação | Sinaliza e preserva o evento para contagens. A Gold exclui a duração inválida. |
# MAGIC
# MAGIC A ausência de encerramento é válida. Uma ocorrência pode violar
# MAGIC várias regras e conta uma vez em `rejeitados`. A coleta mais
# MAGIC recente prevalece. A Silver avança a versão mesmo quando o hash é
# MAGIC igual para bloquear uma revisão mais antiga que chegue depois.

# COMMAND ----------

def aplicar_lote(bronze):
    esperados = bronze.agg(F.coalesce(F.sum("eventos_recebidos"), F.lit(0))).first()[0]
    campos = aplicar_regras(normalizar_eventos(bronze))
    contagens = contar_qualidade(campos)
    if contagens["linhas"] != esperados:
        raise ValueError("A extração do JSON para a Silver perdeu registros da Bronze.")

    origem = selecionar_versoes(campos, spark.table(target))
    ids = origem.count()
    metricas = {
        "num_affected_rows": 0, "num_inserted_rows": 0,
        "num_updated_rows": 0, "num_deleted_rows": 0,
    }
    if ids:
        origem.createOrReplaceTempView("eonet_origem_merge")
        metricas = spark.sql(f"""
            MERGE INTO {target} AS destino
            USING eonet_origem_merge AS origem
            ON destino.id = origem.id
            WHEN MATCHED AND (
                origem.coletado_em > destino.coletado_em
                OR (origem.coletado_em = destino.coletado_em
                    AND origem.arquivo_origem < destino.arquivo_origem)
            ) THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
        """).first().asDict()

    if not anteriores:
        estado = spark.table(target).agg(F.count("*").alias("linhas"), F.countDistinct("id").alias("ids")).first()
        if estado.linhas != estado.ids or estado.ids != ids:
            raise ValueError("A Silver diverge dos IDs distintos válidos na leitura inicial.")

    resultado = {
        "bronze_registros": esperados,
        "rejeitados": contagens["rejeitados"],
        "ocorrencias_duplicadas": esperados - contagens["rejeitados"] - ids,
        "ids_distintos_lote": ids,
        "regras": {regra: {"violacoes": contagens[regra], "acao": acao} for regra, acao in REGRAS.items()},
        "merge": metricas,
    }
    return resultado

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Avançar o progresso após o MERGE
# MAGIC Em uma falha após o MERGE, o mesmo intervalo pode ser lido na
# MAGIC próxima tentativa. A chave e a condição de versão mantêm a
# MAGIC escrita idempotente. Sem versões novas, nenhuma Bronze é lida.

# COMMAND ----------

if lotes:
    bronze = lotes[0]
    for lote in lotes[1:]:
        bronze = bronze.unionByName(lote)
    resultado = aplicar_lote(bronze)

    spark.createDataFrame(
        avancos, "tabela STRING, tabela_id STRING, alvo_id STRING, versao BIGINT"
    ).createOrReplaceTempView("eonet_avanco_bronze")
    spark.sql(f"""
        MERGE INTO {progresso} AS destino
        USING eonet_avanco_bronze AS origem
        ON destino.tabela = origem.tabela
        WHEN MATCHED AND origem.versao > destino.versao THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)
else:
    resultado = {
        "bronze_registros": 0, "rejeitados": 0, "ocorrencias_duplicadas": 0, "ids_distintos_lote": 0,
        "regras": {regra: {"violacoes": 0, "acao": acao} for regra, acao in REGRAS.items()},
        "merge": {"num_affected_rows": 0, "num_inserted_rows": 0, "num_updated_rows": 0, "num_deleted_rows": 0},
    }

resultado["modo_leitura"] = "inicial" if not anteriores else "incremental"
resultado["versoes_processadas"] = {tabela: versao for tabela, _, _, versao in avancos}
print(json.dumps(resultado, sort_keys=True))
dbutils.notebook.exit(json.dumps(resultado, sort_keys=True))
