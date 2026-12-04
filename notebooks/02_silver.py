# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Silver
# MAGIC Lê `bronze.wildfires_raw` e `bronze.severestorms_raw` e mantém
# MAGIC `silver.eventos` com uma linha por ID da NASA EONET. No Job, execute
# MAGIC após as duas cargas Bronze. Use o mesmo `catalog` em todas as etapas.
# MAGIC
# MAGIC ## 1. Declarar o contrato
# MAGIC
# MAGIC O schema Delta descreve a saída. O schema do JSON orienta a leitura do
# MAGIC payload bruto. As datas usadas nos cálculos são convertidas para UTC.
# MAGIC A Silver consolida todos os snapshots Bronze do catálogo. O recorte
# MAGIC analítico por data é aplicado na Gold.

# COMMAND ----------

import json
import re

from pyspark.sql import Window
from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "eonet_dev")
catalog = dbutils.widgets.get("catalog")
if not re.fullmatch(r"[a-z][a-z0-9_]*", catalog):
    raise ValueError("Nome de catálogo inválido.")

spark.conf.set("spark.sql.session.timeZone", "UTC")
target = f"{catalog}.silver.eventos"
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

payload_schema = """
STRUCT<events: ARRAY<STRUCT<
    id: STRING, title: STRING, closed: STRING,
    categories: ARRAY<STRUCT<id: STRING>>,
    sources: ARRAY<STRUCT<id: STRING>>,
    geometry: ARRAY<STRUCT<date: STRING, type: STRING, coordinates: STRING,
                          magnitudeValue: STRING, magnitudeUnit: STRING, magnitudeDescription: STRING>>
>>>
"""

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Extrair os eventos e aplicar as regras de qualidade
# MAGIC
# MAGIC Cada objeto de `events` vira uma ocorrência. A contagem dessas ocorrências
# MAGIC deve bater com a soma de `eventos_recebidos` na Bronze.
# MAGIC
# MAGIC | Regra | Tratamento |
# MAGIC | --- | --- |
# MAGIC | ID ausente ou vazio | Rejeita a ocorrência. |
# MAGIC | Nenhuma data de observação válida | Rejeita a ocorrência. |
# MAGIC | Nenhum identificador de categoria | Rejeita a ocorrência. |
# MAGIC | Encerramento ilegível ou anterior à primeira observação | Sinaliza e preserva a ocorrência para contagens. A Gold exclui o intervalo da mediana de duração. |
# MAGIC
# MAGIC A ausência de encerramento é válida. Uma ocorrência pode violar mais de
# MAGIC uma regra e ainda conta uma única vez em `rejeitados`.

# COMMAND ----------

bronze = spark.table(f"{catalog}.bronze.wildfires_raw").unionByName(
    spark.table(f"{catalog}.bronze.severestorms_raw")
)
esperados = bronze.agg(F.coalesce(F.sum("eventos_recebidos"), F.lit(0))).first()[0]
registros = bronze.select(
    "coletado_em",
    F.col("_source_file").alias("arquivo_origem"),
    F.explode(F.from_json("payload", payload_schema)["events"]).alias("evento"),
)
categorias = "array_sort(array_distinct(filter(transform(evento.categories, x -> x.id), x -> x IS NOT NULL)))"
fontes = "array_sort(array_distinct(filter(transform(evento.sources, x -> x.id), x -> x IS NOT NULL)))"
observacoes = """
array_sort(array_distinct(filter(
    transform(evento.geometry, x -> try_cast(x.date AS TIMESTAMP)), x -> x IS NOT NULL
)))
"""
campos = registros.select(
    F.trim("evento.id").alias("id"),
    F.col("evento.title").alias("titulo"),
    F.expr(categorias).alias("categorias"),
    F.expr(fontes).alias("fontes"),
    F.expr(observacoes).alias("observacoes_utc"),
    F.col("evento.closed").isNotNull().alias("encerramento_informado"),
    F.expr("try_cast(evento.closed AS TIMESTAMP)").alias("encerrado_em"),
    F.col("evento.closed").alias("encerramento_original"),
    F.sort_array("evento.geometry").alias("geometrias"),
    "coletado_em",
    "arquivo_origem",
).withColumn("primeira_observacao", F.array_min("observacoes_utc"))

campos = (
    campos
    .withColumn("id_invalido", F.col("id").isNull() | (F.col("id") == ""))
    .withColumn("observacao_invalida", F.col("primeira_observacao").isNull())
    .withColumn("categoria_invalida", F.col("categorias").isNull() | (F.size("categorias") == 0))
    .withColumn(
        "encerramento_invalido",
        F.col("encerramento_informado")
        & (F.col("encerrado_em").isNull()
           | F.coalesce(F.col("encerrado_em") < F.col("primeira_observacao"), F.lit(False))),
    )
    .withColumn("rejeitado", F.col("id_invalido") | F.col("observacao_invalida") | F.col("categoria_invalida"))
)

regras = {
    "id_invalido": "rejeita",
    "observacao_invalida": "rejeita",
    "categoria_invalida": "rejeita",
    "encerramento_invalido": "marca e exclui do cálculo de duração",
}
contagens = campos.agg(
    F.count("*").alias("linhas"),
    F.count_if("rejeitado").alias("rejeitados"),
    *(F.count_if(regra).alias(regra) for regra in regras),
).first().asDict()
if contagens["linhas"] != esperados:
    raise ValueError("A extração do JSON para a Silver perdeu registros da Bronze.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Escolher a versão e executar o MERGE
# MAGIC
# MAGIC Um evento pode aparecer em vários arquivos. Antes do `MERGE`, retenha
# MAGIC a coleta mais recente de cada ID. O caminho do arquivo resolve empates
# MAGIC com o mesmo conteúdo. Se o mesmo ID e horário de coleta tiverem hashes
# MAGIC distintos, a tarefa falha para que os arquivos sejam conferidos.
# MAGIC
# MAGIC O `MERGE` insere IDs novos e atualiza um ID existente quando a coleta é
# MAGIC mais recente e o conteúdo mudou. Para revisar um caso, use
# MAGIC `arquivo_origem` e `coletado_em` para localizar a resposta na Bronze.
# MAGIC
# MAGIC Na saída, confira **registros Bronze = rejeitados + ocorrências
# MAGIC duplicadas + IDs Silver**. Em uma repetição com os mesmos arquivos,
# MAGIC `merge.num_affected_rows` deve ser zero.

# COMMAND ----------

aceitos = campos.where(~F.col("rejeitado")).withColumn(
    "hash_conteudo",
    F.sha2(F.to_json(F.struct(
        "id", "titulo", "categorias", "fontes", "encerramento_original", "geometrias",
    )), 256),
)
conflitos = (
    aceitos.groupBy("id", "coletado_em")
    .agg(F.countDistinct("hash_conteudo").alias("versoes"))
    .where("versoes > 1")
    .count()
)
if conflitos:
    raise ValueError(f"{conflitos} IDs têm conteúdo divergente na mesma versão.")

ordem = Window.partitionBy("id").orderBy(F.desc("coletado_em"), F.asc("arquivo_origem"))
origem = (
    aceitos.withColumn("_ordem", F.row_number().over(ordem)).where("_ordem = 1")
    .select(*spark.table(target).columns)
)
ids_distintos = origem.count()
duplicados = esperados - contagens["rejeitados"] - ids_distintos
origem.createOrReplaceTempView("eonet_origem_merge")

metrics = spark.sql(f"""
MERGE INTO {target} AS destino
USING eonet_origem_merge AS origem
ON destino.id = origem.id
WHEN MATCHED AND origem.coletado_em > destino.coletado_em
     AND origem.hash_conteudo <> destino.hash_conteudo THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
""").first().asDict()

silver = spark.table(target)
estado = silver.agg(
    F.count("*").alias("linhas"),
    F.countDistinct("id").alias("ids"),
).first()
if estado.linhas != estado.ids or estado.ids != ids_distintos:
    raise ValueError("A Silver diverge dos IDs distintos válidos da Bronze.")

resultado = {
    "bronze_registros": esperados,
    "rejeitados": contagens["rejeitados"],
    "ocorrencias_duplicadas": duplicados,
    "silver_ids": estado.ids,
    "regras": {regra: {"violacoes": contagens[regra], "acao": acao} for regra, acao in regras.items()},
    "merge": metrics,
}
print(json.dumps(resultado, sort_keys=True))
dbutils.notebook.exit(json.dumps(resultado, sort_keys=True))
