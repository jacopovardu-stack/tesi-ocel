"""Percorsi e connessioni locali condivisi dai comandi della piattaforma."""

from pathlib import Path


RADICE = Path(__file__).resolve().parents[1]
SQL = RADICE / "sql"
DATASET = RADICE / "data" / "order-management.sqlite"
ARCHIVIO = Path("output_demo_sqlite/replay_distribuito.sqlite")

ODBC = (
    "DRIVER={ODBC Driver 18 for SQL Server};SERVER=localhost;"
    "Trusted_Connection=yes;Encrypt=yes;TrustServerCertificate=yes;"
)
OCEL_SOURCE = ODBC + "DATABASE=OCEL_SOURCE;"
LOGISTICS_DWH = ODBC + "DATABASE=LOGISTICS_DWH;"
