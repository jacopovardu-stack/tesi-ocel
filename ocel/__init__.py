"""Configurazione locale condivisa dai processi della piattaforma."""

import os
from pathlib import Path

RADICE = Path(__file__).resolve().parents[1]
SQL = RADICE / "sql"
DATASET = RADICE / "data" / "order-management.sqlite"

PORTA = int(os.getenv("OCEL_PORTA", "1433"))
if not 1 <= PORTA <= 65535:
    raise ValueError("Porta SQL non valida.")
SERVER = f"tcp:127.0.0.1,{PORTA}"
SPN = os.getenv("OCEL_SPN", f"MSSQLSvc/{os.environ.get('COMPUTERNAME', 'localhost')}:{PORTA}")
if any(c in SPN for c in ";{}\r\n"):
    raise ValueError("OCEL_SPN non valido.")
ODBC = (
    f"DRIVER={{ODBC Driver 18 for SQL Server}};SERVER={SERVER};"
    "Trusted_Connection=yes;Encrypt=yes;TrustServerCertificate=yes;"
) + (f"ServerSPN={SPN};" if SPN else "")
OCEL_SOURCE = ODBC + "DATABASE=OCEL_SOURCE;"
LOGISTICS_DWH = ODBC + "DATABASE=LOGISTICS_DWH;"
