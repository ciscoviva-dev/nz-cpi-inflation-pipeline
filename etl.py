"""
End-to-End ETL Pipeline: Stats NZ Consumers Price Index (CPI) — All Groups, Tradeables & Non-Tradeables
Architecture: Data Sources -> ETL (Clean/Compute YoY %) -> SQLite Warehouse -> BI JSON Mart
"""

from __future__ import annotations

import csv
import hashlib
import json
import sqlite3
import urllib.request
from pathlib import Path

SOURCE_URL = (
    "https://www.stats.govt.nz/assets/Uploads/Consumers-price-index/"
    "Consumers-price-index-September-2026-quarter/Download-data/"
    "consumers-price-index-september-2026-quarter-tradeables-and-non-tradeables.csv"
)

ROOT = Path(__file__).resolve().parent.parent
RAW_PATH = ROOT / "data" / "raw" / "stats_nz_cpi_2026.csv"
DB_PATH = ROOT / "data" / "warehouse" / "nz_stats.db"
MART_PATH = ROOT / "src" / "data" / "nz_cpi_mart.json"

TARGET_SERIES = {
    "CPIQ.SE9A": "All groups",
    "CPIQ.SE9NS6500": "Non-tradeables",
    "CPIQ.SE9NS6000": "Tradeables",
}


def extract() -> Path:
    RAW_PATH.parent.mkdir(parents=True, exist_ok=True)
    if not RAW_PATH.exists():
        req = urllib.request.Request(SOURCE_URL, headers={"User-Agent": "Mozilla/5.0"})
        with urllib.request.urlopen(req, timeout=30) as resp:
            RAW_PATH.write_bytes(resp.read())
    return RAW_PATH


def transform_and_load(csv_path: Path) -> dict:
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(DB_PATH)
    cur = conn.cursor()

    cur.executescript(
        """
        DROP TABLE IF EXISTS fact_cpi;
        CREATE TABLE fact_cpi (
            series_ref TEXT NOT NULL,
            series_label TEXT NOT NULL,
            period TEXT NOT NULL,
            year INTEGER NOT NULL,
            quarter INTEGER NOT NULL,
            index_value REAL NOT NULL,
            status TEXT NOT NULL,
            PRIMARY KEY (series_ref, period)
        );
        """
    )

    rows_read = 0
    rows_loaded = 0
    rows_skipped = 0

    with csv_path.open("r", encoding="utf-8-sig", newline="") as f:
        reader = csv.DictReader(f)
        for row in reader:
            rows_read += 1
            ref = row["Series_reference"].strip()
            period = row["Period"].strip()
            val_str = row["Data_value"].strip()
            units = row["UNITS"].strip()
            status = row["STATUS"].strip()

            if ref not in TARGET_SERIES or units != "Index":
                continue

            try:
                val = float(val_str)
                year_str, q_str = period.split(".")
                year = int(year_str)
                quarter = {"03": 1, "06": 2, "09": 3, "12": 4}[q_str]
            except (ValueError, KeyError):
                rows_skipped += 1
                continue

            cur.execute(
                """
                INSERT OR REPLACE INTO fact_cpi
                (series_ref, series_label, period, year, quarter, index_value, status)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (ref, TARGET_SERIES[ref], period, year, quarter, val, status),
            )
            rows_loaded += 1

    # Compute YoY annual inflation % via SQL self-join
    cur.executescript(
        """
        DROP VIEW IF EXISTS vw_cpi_yoy;
        CREATE VIEW vw_cpi_yoy AS
        SELECT
            c.series_label,
            c.period,
            c.year,
            c.quarter,
            ROUND(c.index_value, 2) AS index_value,
            ROUND(((c.index_value - p.index_value) / p.index_value) * 100.0, 2) AS yoy_pct
        FROM fact_cpi c
        JOIN fact_cpi p
          ON c.series_ref = p.series_ref
         AND c.year = p.year + 1
         AND c.quarter = p.quarter
        WHERE c.year >= 2005
        ORDER BY c.year, c.quarter, c.series_label;
        """
    )
    conn.commit()

    series_map: dict[str, list[dict[str, float | int | str]]] = {
        label: [] for label in TARGET_SERIES.values()
    }
    for label, period, year, quarter, idx_val, yoy_pct in cur.execute(
        "SELECT series_label, period, year, quarter, index_value, yoy_pct FROM vw_cpi_yoy"
    ):
        series_map[label].append(
            {
                "period": f"{year} Q{quarter}",
                "year": year,
                "quarter": quarter,
                "index": idx_val,
                "yoyPct": yoy_pct,
            }
        )

    conn.close()

    all_periods = series_map["All groups"]
    mart = {
        "metadata": {
            "source": "Stats NZ — Consumers price index: September 2026 quarter (tradeables and non-tradeables)",
            "sourceUrl": SOURCE_URL,
            "rowsExtracted": rows_read,
            "rowsLoaded": rows_loaded,
            "rowsSkipped": rows_skipped,
            "minPeriod": all_periods[0]["period"] if all_periods else "",
            "maxPeriod": all_periods[-1]["period"] if all_periods else "",
            "sha256": hashlib.sha256(csv_path.read_bytes()).hexdigest()[:12],
        },
        "series": series_map,
    }
    MART_PATH.parent.mkdir(parents=True, exist_ok=True)
    MART_PATH.write_text(json.dumps(mart, indent=2), encoding="utf-8")
    return mart["metadata"]


if __name__ == "__main__":
    raw = extract()
    meta = transform_and_load(raw)
    print("CPI ETL complete:", json.dumps(meta, indent=2))
