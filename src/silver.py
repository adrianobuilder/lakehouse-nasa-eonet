"""Contrato da resposta, qualidade e seleção de versões para a Silver."""

from pyspark.sql import Window
from pyspark.sql import functions as F


PAYLOAD_SCHEMA = """
STRUCT<events: ARRAY<STRUCT<
    id: STRING, title: STRING, closed: STRING,
    categories: ARRAY<STRUCT<id: STRING>>,
    sources: ARRAY<STRUCT<id: STRING>>,
    geometry: ARRAY<STRUCT<date: STRING, type: STRING, coordinates: STRING,
                          magnitudeValue: STRING, magnitudeUnit: STRING, magnitudeDescription: STRING>>
>>>
"""

REGRAS = {
    "id_invalido": "rejeita",
    "observacao_invalida": "rejeita",
    "categoria_invalida": "rejeita",
    "encerramento_invalido": "marca e exclui do cálculo de duração",
}


def normalizar_eventos(bronze):
    registros = bronze.select(
        "coletado_em",
        F.col("_source_file").alias("arquivo_origem"),
        F.explode(F.from_json("payload", PAYLOAD_SCHEMA)["events"]).alias("evento"),
    )
    categorias = "array_sort(array_distinct(filter(transform(evento.categories, x -> x.id), x -> x IS NOT NULL)))"
    fontes = "array_sort(array_distinct(filter(transform(evento.sources, x -> x.id), x -> x IS NOT NULL)))"
    observacoes = """
    array_sort(array_distinct(filter(
        transform(evento.geometry, x -> try_cast(x.date AS TIMESTAMP)), x -> x IS NOT NULL
    )))
    """
    return registros.select(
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


def aplicar_regras(campos):
    return (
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


def contar_qualidade(campos):
    return campos.agg(
        F.count("*").alias("linhas"),
        F.count_if("rejeitado").alias("rejeitados"),
        *(F.count_if(regra).alias(regra) for regra in REGRAS),
    ).first().asDict()


def selecionar_versoes(campos, destino):
    aceitos = campos.where(~F.col("rejeitado")).withColumn(
        "hash_conteudo",
        F.sha2(F.to_json(F.struct(
            "id", "titulo", "categorias", "fontes", "encerramento_original", "geometrias",
        )), 256),
    )
    conflitos_lote = (
        aceitos.groupBy("id", "coletado_em")
        .agg(F.countDistinct("hash_conteudo").alias("versoes"))
        .where("versoes > 1")
    )
    if conflitos_lote.limit(1).count():
        raise ValueError("O lote contém um ID com conteúdos divergentes na mesma versão.")

    conflitos_destino = aceitos.alias("lote").join(destino.alias("destino"), ["id", "coletado_em"]).where(
        F.col("lote.hash_conteudo") != F.col("destino.hash_conteudo")
    )
    if conflitos_destino.limit(1).count():
        raise ValueError("Uma versão do lote diverge da mesma versão já gravada na Silver.")

    ordem = Window.partitionBy("id").orderBy(F.desc("coletado_em"), F.asc("arquivo_origem"))
    return (
        aceitos.withColumn("_ordem", F.row_number().over(ordem))
        .where("_ordem = 1")
        .select(*destino.columns)
    )
