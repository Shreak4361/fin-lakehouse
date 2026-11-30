"""Builds NSE Bhavcopy URLs. NSE changed formats in July 2024."""
from datetime import date

UDIFF_START = date(2024, 7, 8)  # first day of the new format; verify on NSE's reports page
BASE_LEGACY = "https://nsearchives.nseindia.com/content/historical/EQUITIES"
BASE_UDIFF = "https://nsearchives.nseindia.com/content/cm"
MONTHS = ["JAN", "FEB", "MAR", "APR", "MAY", "JUN",
          "JUL", "AUG", "SEP", "OCT", "NOV", "DEC"]


def get_format(d: date) -> str:
    return "udiff" if d >= UDIFF_START else "legacy"


def build_url(d: date) -> str:
    if get_format(d) == "udiff":
        return f"{BASE_UDIFF}/BhavCopy_NSE_CM_0_0_0_{d:%Y%m%d}_F_0000.csv.zip"
    mon = MONTHS[d.month - 1]
    return f"{BASE_LEGACY}/{d.year}/{mon}/cm{d.day:02d}{mon}{d.year}bhav.csv.zip"