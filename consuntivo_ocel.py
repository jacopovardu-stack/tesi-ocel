"""Calcola e pubblica il consuntivo degli ordini dal dataset Order Management OCEL 2.0 v3."""

import argparse
import sqlite3
import time
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path


DATABASE = Path("data/order-management.sqlite")
ARCHIVIO = Path("output_demo_sqlite/replay_distribuito.sqlite")
QUERY = Path(__file__).resolve().parent / "sql" / "consuntivo_ordini.sql"
SCHEMA = (
    """
    CREATE TABLE IF NOT EXISTS esecuzioni_consuntivo (
        id_consuntivo INTEGER PRIMARY KEY,
        sorgente TEXT NOT NULL,
        fino_a_utc TEXT,
        avvio_utc TEXT NOT NULL,
        calcolo_ms REAL NOT NULL,
        ordini INTEGER NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS consuntivo_ordini (
        id_consuntivo INTEGER NOT NULL REFERENCES esecuzioni_consuntivo(id_consuntivo),
        ordine TEXT NOT NULL,
        inserimento_utc TEXT NOT NULL,
        articoli_previsti INTEGER NOT NULL CHECK (articoli_previsti > 0),
        articoli_consegnati INTEGER NOT NULL CHECK (articoli_consegnati BETWEEN 0 AND articoli_previsti),
        colli INTEGER NOT NULL CHECK (colli >= 0),
        prima_consegna_utc TEXT,
        consegna_completa_utc TEXT,
        tentativi_falliti INTEGER NOT NULL CHECK (tentativi_falliti >= 0),
        eccezioni_aperte INTEGER NOT NULL CHECK (eccezioni_aperte BETWEEN 0 AND colli),
        tempo_consegna_completa_s INTEGER CHECK (tempo_consegna_completa_s >= 0),
        PRIMARY KEY (id_consuntivo, ordine),
        CHECK ((articoli_consegnati = articoli_previsti) = (consegna_completa_utc IS NOT NULL)),
        CHECK ((consegna_completa_utc IS NULL) = (tempo_consegna_completa_s IS NULL))
    )
    """,
    """
    CREATE VIEW IF NOT EXISTS ultimo_consuntivo_ordini AS
    SELECT o.*, e.fino_a_utc
    FROM consuntivo_ordini o JOIN esecuzioni_consuntivo e USING (id_consuntivo)
    WHERE o.id_consuntivo = (SELECT MAX(id_consuntivo) FROM esecuzioni_consuntivo)
    """,
)


def taglio_utc(valore):
    if valore is None:
        return None
    taglio = datetime.fromisoformat(valore)
    if taglio.tzinfo is None:
        raise ValueError("Il taglio storico deve includere il fuso orario, per esempio 2024-02-20T16:00:00Z.")
    return taglio.astimezone(timezone.utc).isoformat()


def pubblica(archivio, sorgente, fino_a_utc, avvio_utc, calcolo_ms, righe):
    archivio.parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(archivio, timeout=30)) as db:
        db.execute("PRAGMA foreign_keys = ON")
        with db:
            db.execute("BEGIN IMMEDIATE")
            tabelle = {r[0] for r in db.execute("SELECT name FROM sqlite_schema WHERE type = 'table'")}
            if tabelle and tabelle.isdisjoint({"esecuzioni_distribuite", "esecuzioni_consuntivo"}):
                raise ValueError(f"L'archivio contiene tabelle estranee al progetto OCEL: {archivio}")
            for istruzione in SCHEMA:
                db.execute(istruzione)
            id_consuntivo = db.execute("""
                INSERT INTO esecuzioni_consuntivo (sorgente, fino_a_utc, avvio_utc, calcolo_ms, ordini)
                VALUES (?, ?, ?, ?, ?)
            """, (sorgente, fino_a_utc, avvio_utc, calcolo_ms, len(righe))).lastrowid
            db.executemany("""
                INSERT INTO consuntivo_ordini (
                    id_consuntivo, ordine, inserimento_utc, articoli_previsti, articoli_consegnati, colli,
                    prima_consegna_utc, consegna_completa_utc, tentativi_falliti, eccezioni_aperte,
                    tempo_consegna_completa_s
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, ((id_consuntivo, *riga) for riga in righe))
    return id_consuntivo


def esegui_consuntivo(database=DATABASE, archivio=ARCHIVIO, *, fino_a=None):
    """Pubblica un consuntivo e restituisce il suo identificativo e il numero di ordini."""
    fino_a_utc = taglio_utc(fino_a)
    database = Path(database).resolve(strict=True)
    archivio = Path(archivio).resolve()
    if archivio == database or (archivio.exists() and database.samefile(archivio)):
        raise ValueError("Il database OCEL e l'archivio operativo devono essere distinti.")

    avvio_utc = datetime.now(timezone.utc).isoformat(timespec="milliseconds")
    query = QUERY.read_text(encoding="utf-8")
    with closing(sqlite3.connect(database.as_uri() + "?mode=ro", uri=True, timeout=30)) as db:
        inizio = time.perf_counter()
        righe = db.execute(query, {"fino_a_utc": fino_a_utc}).fetchall()
        calcolo_ms = (time.perf_counter() - inizio) * 1_000
    id_consuntivo = pubblica(archivio, database.name, fino_a_utc, avvio_utc, calcolo_ms, righe)
    return id_consuntivo, len(righe)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", type=Path, default=DATABASE, help="Dataset SQLite OCEL in sola lettura.")
    parser.add_argument("--archivio", type=Path, default=ARCHIVIO, help="Archivio SQLite per le tabelle pubblicate.")
    parser.add_argument("--fino-a", help="Taglio esclusivo in formato ISO 8601 con fuso orario. Default log completo.")
    args = parser.parse_args()
    try:
        id_consuntivo, ordini = esegui_consuntivo(args.database, args.archivio, fino_a=args.fino_a)
    except (OSError, sqlite3.Error, ValueError, OverflowError) as errore:
        parser.exit(1, f"Errore nel consuntivo: {errore}\n")
    print(f"Consuntivo {id_consuntivo} | {ordini} ordini pubblicati")
    print(f"Archivio: {args.archivio.resolve()}")


if __name__ == "__main__":
    main()
