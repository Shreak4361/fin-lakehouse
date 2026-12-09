"""Data quality rules. Each rule is a condition that is True when the row FAILS."""
from pyspark.sql import DataFrame, functions as F


def _fails(cond):
    # A null result means "couldn't check", so treat it as a failure.
    return F.coalesce(cond, F.lit(True))


def rule_conditions() -> dict:
    c = F.col
    return {
        "missing_key": _fails(c("trade_date").isNull() | c("symbol").isNull() | (c("symbol") == "")),
        "price_not_positive": _fails(
            (c("open") <= 0) | (c("high") <= 0) | (c("low") <= 0) | (c("close") <= 0)),
        "high_below_low": _fails(c("high") < c("low")),
        "ohlc_out_of_range": _fails(
            (c("open") > c("high")) | (c("open") < c("low")) |
            (c("close") > c("high")) | (c("close") < c("low"))),
        "invalid_volume": _fails(c("volume") < 0),
        "date_mismatch": _fails(c("trade_date") != c("file_date")),
    }


def validate(df: DataFrame):
    """Split a DataFrame into (good_rows, quarantined_rows)."""
    checks = [F.when(cond, F.lit(name)) for name, cond in rule_conditions().items()]
    flagged = df.withColumn(
        "dq_failures", F.filter(F.array(*checks), lambda x: x.isNotNull()))
    good = flagged.filter(F.size("dq_failures") == 0).drop("dq_failures")
    bad = (flagged.filter(F.size("dq_failures") > 0)
           .withColumn("quarantined_at", F.current_timestamp()))
    return good, bad