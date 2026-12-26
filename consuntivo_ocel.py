"""Ricalcola gli ordini da OCEL_SOURCE e pubblica il consuntivo in LOGISTICS_DWH."""

import argparse
from contextlib import closing
from datetime import datetime, timezone

import pyodbc

from ocel import LOGISTICS_DWH, SQL


def taglio_utc(valore):
    if valore is None:
        return None
    taglio = datetime.fromisoformat(valore)
    if taglio.tzinfo is None:
        raise ValueError("Il taglio storico deve includere il fuso orario, per esempio 2024-02-20T16:00:00Z.")
    return taglio.astimezone(timezone.utc).isoformat()


def esegui_consuntivo(*, fino_a=None):
    """Pubblica in una sola transazione il riepilogo e le righe per ordine."""
    taglio = taglio_utc(fino_a)
    schema = (SQL / "crea_consuntivo.sql").read_text(encoding="utf-8")
    query = (SQL / "consuntivo_ordini.sql").read_text(encoding="utf-8")
    with closing(pyodbc.connect(LOGISTICS_DWH, timeout=8, autocommit=False)) as db:
        with db:
            db.execute(schema)
            id_consuntivo, ordini = db.execute(query, taglio).fetchone()
            if taglio is None and ordini != 2000:
                raise ValueError(f"Attesi 2000 ordini sul dataset v3 completo, trovati {ordini}.")
    return id_consuntivo, ordini


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--fino-a", help="Taglio esclusivo ISO 8601 con fuso orario. Default log completo.")
    args = parser.parse_args()
    try:
        id_consuntivo, ordini = esegui_consuntivo(fino_a=args.fino_a)
    except (OSError, pyodbc.Error, ValueError, OverflowError) as errore:
        parser.exit(1, f"Errore nel consuntivo: {errore}\n")
    print(f"Consuntivo {id_consuntivo} | {ordini} ordini pubblicati in LOGISTICS_DWH.batch.consuntivo_ordini")


if __name__ == "__main__":
    main()
