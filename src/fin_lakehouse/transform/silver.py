"""Bronze -> Silver: unify two NSE formats into one clean schema."""
from pyspark.sql import DataFrame, Window, functions as F

PRICE, QTY, VALUE = "decimal(18,4)", "bigint", "decimal(24,4)"


def _cast(col: str, dtype: str):
    # try_cast returns null on bad input instead of failing the whole job
    return F.expr(f"try_cast(`{col}` AS {dtype})")


def _file_date():
    return F.to_date(F.regexp_extract("_source_file", r"(\d{8})\.csv$", 1), "yyyyMMdd")


def standardize_legacy(df: DataFrame) -> DataFrame:
    return df.select(
        F.to_date(F.expr("try_to_timestamp(`TIMESTAMP`, 'dd-MMM-yyyy')")).alias("trade_date"),
        _file_date().alias("file_date"),
        F.upper(F.trim("SYMBOL")).alias("symbol"),
        F.upper(F.trim("SERIES")).alias("series"),
        F.trim("ISIN").alias("isin"),
        _cast("OPEN", PRICE).alias("open"),
        _cast("HIGH", PRICE).alias("high"),
        _cast("LOW", PRICE).alias("low"),
        _cast("CLOSE", PRICE).alias("close"),
        _cast("LAST", PRICE).alias("last_price"),
        _cast("PREVCLOSE", PRICE).alias("prev_close"),
        _cast("TOTTRDQTY", QTY).alias("volume"),
        _cast("TOTTRDVAL", VALUE).alias("turnover"),
        _cast("TOTALTRADES", QTY).alias("num_trades"),
        F.col("_format_version").alias("source_format"),
        F.col("_source_file").alias("source_file"),
        F.col("_ingest_ts").alias("ingested_at"),
    )


def standardize_udiff(df: DataFrame) -> DataFrame:
    return df.select(
        F.expr("try_cast(`TradDt` AS date)").alias("trade_date"),
        _file_date().alias("file_date"),
        F.upper(F.trim("TckrSymb")).alias("symbol"),
        F.upper(F.trim("SctySrs")).alias("series"),
        F.trim("ISIN").alias("isin"),
        _cast("OpnPric", PRICE).alias("open"),
        _cast("HghPric", PRICE).alias("high"),
        _cast("LwPric", PRICE).alias("low"),
        _cast("ClsPric", PRICE).alias("close"),
        _cast("LastPric", PRICE).alias("last_price"),
        _cast("PrvsClsgPric", PRICE).alias("prev_close"),
        _cast("TtlTradgVol", QTY).alias("volume"),
        _cast("TtlTrfVal", VALUE).alias("turnover"),
        _cast("TtlNbOfTxsExctd", QTY).alias("num_trades"),
        F.col("_format_version").alias("source_format"),
        F.col("_source_file").alias("source_file"),
        F.col("_ingest_ts").alias("ingested_at"),
    )


def build_standardized(legacy: DataFrame, udiff: DataFrame, allowed_series=("EQ",)) -> DataFrame:
    unified = standardize_legacy(legacy).unionByName(standardize_udiff(udiff))
    return unified.filter(F.col("series").isin(list(allowed_series)))   # business filter


def dedupe(df: DataFrame) -> DataFrame:
    w = (Window.partitionBy("trade_date", "symbol", "series")
         .orderBy(F.col("ingested_at").desc(), F.col("source_file").desc()))
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def merge_silver(spark, df: DataFrame, target: str):
    """Upsert: reruns update existing rows instead of duplicating them."""
    from delta.tables import DeltaTable
    if not spark.catalog.tableExists(target):
        df.limit(0).write.format("delta").saveAsTable(target)
    (DeltaTable.forName(spark, target).alias("t")
     .merge(df.alias("s"),
            "t.trade_date = s.trade_date AND t.symbol = s.symbol AND t.series = s.series")
     .whenMatchedUpdateAll()
     .whenNotMatchedInsertAll()
     .execute())