from datetime import date
from fin_lakehouse.ingestion.nse.urls import build_url, get_format


def test_legacy_url():
    assert build_url(date(2024, 1, 2)).endswith("/2024/JAN/cm02JAN2024bhav.csv.zip")


def test_udiff_url():
    assert build_url(date(2024, 7, 8)).endswith("BhavCopy_NSE_CM_0_0_0_20240708_F_0000.csv.zip")


def test_format_switch():
    assert get_format(date(2024, 7, 5)) == "legacy"
    assert get_format(date(2024, 7, 8)) == "udiff"