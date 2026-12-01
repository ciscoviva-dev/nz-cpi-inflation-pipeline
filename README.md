# NZ Inflation (CPI) — Tradeables vs Non-Tradeables Pipeline

Reproducible ETL and SQL warehouse pipeline tracking New Zealand headline, domestic (**non-tradeables**), and imported (**tradeables**) inflation from **Stats NZ** *Consumers Price Index (September 2026 quarter)*.

## Architecture

```text
Stats NZ CPI CSV (16,986 rows)
   └─► Python ETL (filter CPIQ.SE9A / CPIQ.SE9NS6500 / CPIQ.SE9NS6000, parse YYYY.QQ)
          └─► SQLite Warehouse (fact_cpi + vw_cpi_yoy SQL self-join view)
                 └─► BI JSON Mart (nz_cpi_mart.json)
```

## Run Locally

Python 3.10+ standard library only:

```bash
python etl.py
```

## Attribution

Data sourced from Stats NZ (`stats.govt.nz`), licensed under CC BY 4.0.
