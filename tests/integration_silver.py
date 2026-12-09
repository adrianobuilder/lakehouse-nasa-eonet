"""Exercise the Silver notebook against real Delta tables in a temporary warehouse."""

import json
import os
import runpy
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession


RAIZ = Path(__file__).resolve().parents[1]
BRONZE = "spark_catalog.bronze.wildfires_raw"
SILVER = "spark_catalog.silver.eventos"
PROGRESSO = "spark_catalog.silver.progresso_bronze"


class Widgets:
    def text(self, nome, padrao):
        pass

    def get(self, nome):
        return {"catalog": "spark_catalog", "project_root": str(RAIZ)}[nome]


class SaidaNotebook:
    def exit(self, resultado):
        self.resultado = json.loads(resultado)


class Dbutils:
    def __init__(self):
        self.widgets = Widgets()
        self.notebook = SaidaNotebook()


def executar_silver(spark):
    dbutils = Dbutils()
    runpy.run_path(str(RAIZ / "notebooks/02_silver.py"), init_globals={"spark": spark, "dbutils": dbutils})
    return dbutils.notebook.resultado


def gravar_snapshot(spark, dia, titulo):
    evento = {
        "id": "evento-1",
        "title": titulo,
        "categories": [{"id": "wildfires"}],
        "geometry": [{"date": "2025-01-01T00:00:00Z"}],
    }
    linhas = [(json.dumps({"events": [evento]}), f"/landing/{dia}.json", datetime(2025, 1, dia, tzinfo=timezone.utc), 1)]
    schema = "payload STRING, _source_file STRING, coletado_em TIMESTAMP, eventos_recebidos INT"
    spark.createDataFrame(linhas, schema).write.format("delta").mode("append").saveAsTable(BRONZE)


def verificar_incremental(spark):
    for camada in ("bronze", "silver"):
        spark.sql(f"CREATE SCHEMA {camada}")
    for tabela in (BRONZE, "spark_catalog.bronze.severestorms_raw"):
        spark.sql(f"""CREATE TABLE {tabela} (
            payload STRING, _source_file STRING, coletado_em TIMESTAMP, eventos_recebidos INT
        ) USING DELTA""")

    gravar_snapshot(spark, 1, "Original")
    for tabela in (BRONZE, "spark_catalog.bronze.severestorms_raw"):
        spark.sql(f"ALTER TABLE {tabela} SET TBLPROPERTIES (delta.enableChangeDataFeed = true, delta.appendOnly = true)")

    inicial = executar_silver(spark)
    assert inicial["modo_leitura"] == "inicial" and inicial["bronze_registros"] == 1, inicial
    assert inicial["merge"]["num_inserted_rows"] == 1, inicial
    assert spark.table(PROGRESSO).count() == 2

    repeticao = executar_silver(spark)
    assert repeticao["modo_leitura"] == "incremental" and repeticao["bronze_registros"] == 0, repeticao
    assert repeticao["versoes_processadas"] == {} and repeticao["merge"]["num_affected_rows"] == 0, repeticao

    gravar_snapshot(spark, 3, "Original")
    incremental = executar_silver(spark)
    assert incremental["bronze_registros"] == 1 and incremental["merge"]["num_updated_rows"] == 1, incremental
    assert set(incremental["versoes_processadas"]) == {BRONZE}, incremental

    gravar_snapshot(spark, 2, "Revisão atrasada")
    atrasada = executar_silver(spark)
    assert atrasada["bronze_registros"] == 1 and atrasada["merge"]["num_affected_rows"] == 0, atrasada
    assert spark.table(SILVER).select("titulo").first().titulo == "Original"

    gravar_snapshot(spark, 4, "Revisão nova")
    revisada = executar_silver(spark)
    assert revisada["bronze_registros"] == 1 and revisada["merge"]["num_updated_rows"] == 1, revisada
    assert spark.table(SILVER).select("titulo").first().titulo == "Revisão nova"


def main():
    with TemporaryDirectory() as warehouse:
        builder = (
            SparkSession.builder.master("local[2]")
            .appName("eonet-silver-incremental")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.databricks.delta.snapshotPartitions", "2")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.warehouse.dir", Path(warehouse).as_uri())
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
            .config("spark.jars.repositories", "https://repo.maven.apache.org/maven2")
        )
        jars = os.environ.get("EONET_DELTA_JARS")
        if jars:
            builder.config("spark.jars", jars)
        else:
            configure_spark_with_delta_pip(builder)
        spark = builder.getOrCreate()
        try:
            verificar_incremental(spark)
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
