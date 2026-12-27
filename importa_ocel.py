"""Copia il dataset Order Management v3 in OCEL_SOURCE e verifica ogni riga."""

import argparse
import json
import re
import sqlite3
from collections import Counter
from contextlib import closing
from datetime import datetime
from itertools import batched

import pyodbc

from ocel import DATASET, OCEL_SOURCE


TIPI = {"TEXT": "nvarchar(128)", "REAL": "decimal(19,4)", "TIMESTAMP": "datetimeoffset(0)"}


def identifica(nome):
    if not re.fullmatch(r"[a-z_]+", nome):
        raise ValueError(f"Identificatore inatteso nel dataset: {nome!r}")
    return f"[{nome}]"


def controlla_sorgente(db):
    if db.execute("PRAGMA integrity_check").fetchall() != [("ok",)]:
        raise ValueError("Integrità SQLite non verificata.")
    if db.execute("PRAGMA foreign_key_check").fetchone():
        raise ValueError("Relazioni SQLite non valide.")
    tabelle = ["event_map_type", "object_map_type", "event", "object", "event_object", "object_object"]
    for famiglia in ("event", "object"):
        tipi = db.execute(f"SELECT ocel_type_map FROM {famiglia}_map_type ORDER BY ocel_type_map")
        tabelle.extend(f"{famiglia}_{tipo}" for tipo, in tipi)
    presenti = {n for n, in db.execute("SELECT name FROM sqlite_schema WHERE type='table'")}
    if len(tabelle) != 23 or set(tabelle) != presenti:
        raise ValueError("Schema diverso da Order Management OCEL v3.")
    eventi = db.execute("SELECT COUNT(*) FROM event").fetchone()[0]
    ordini = db.execute("SELECT COUNT(*) FROM object WHERE ocel_type='orders'").fetchone()[0]
    if (eventi, ordini) != (21008, 2000):
        raise ValueError(f"Conteggi inattesi: {eventi} eventi e {ordini} ordini.")
    return tabelle


def istruzioni(db, nome):
    tabella = identifica(nome)
    colonne = db.execute(f"PRAGMA table_info({tabella})").fetchall()
    campi, definizioni, lettura, parametri, valori = [], [], [], [], []
    chiave = {}
    for indice, colonna, tipo, obbligatorio, _, posizione in colonne:
        campo = identifica(colonna)
        campi.append(campo)
        if posizione:
            chiave[posizione] = campo
        nullable = "NOT NULL" if obbligatorio or posizione else "NULL"
        formato = TIPI[tipo]
        collazione = " COLLATE Latin1_General_100_BIN2" if tipo == "TEXT" else ""
        definizioni.append(f"{campo} {formato}{collazione} {nullable}")
        if tipo == "TIMESTAMP":
            # Conserva sia l'ora locale sia l'offset presente nel log OCEL.
            parametri.append(f"{campo} nvarchar(40) '$[{indice}]'")
            valori.append(f"CONVERT(datetimeoffset(0), {campo})")
            lettura.append(
                f"CONVERT(varchar(19), CAST({campo} AS datetime2(0)), 126)"
                f" + DATENAME(TZOFFSET, {campo})"
            )
        else:
            parametri.append(f"{campo} {formato} '$[{indice}]'")
            valori.append(campo)
            lettura.append(campo)
    if chiave:
        pk = ", ".join(chiave[k] for k in sorted(chiave))
        definizioni.append(f"PRIMARY KEY ({pk})")
    for vincolo in db.execute(f"PRAGMA foreign_key_list({tabella})"):
        padre, figlio_id, padre_id = vincolo[2:5]
        definizioni.append(
            f"FOREIGN KEY ({identifica(figlio_id)}) REFERENCES dbo.{identifica(padre)} ({identifica(padre_id)})"
        )
    elenco = ", ".join(campi)
    crea = f"CREATE TABLE dbo.{tabella} ({', '.join(definizioni)})"
    inserisci = (
        f"INSERT INTO dbo.{tabella} ({elenco}) SELECT {', '.join(valori)} "
        f"FROM OPENJSON(CAST(? AS nvarchar(max))) WITH ({', '.join(parametri)})"
    )
    leggi = f"SELECT {', '.join(lettura)} FROM dbo.{tabella}"
    return crea, inserisci, leggi


def normalizza(riga, tipi):
    valori = []
    for valore, tipo in zip(riga, tipi, strict=True):
        if valore is not None and tipo == "TIMESTAMP":
            valore = datetime.fromisoformat(valore).isoformat()
        if valore is not None and tipo == "REAL":
            valore = float(valore)
        valori.append(valore)
    return tuple(valori)


# La verifica deve conservare anche la molteplicità delle righe. Due copie con lo stesso totale possono differire.
def importa(db, cursore, tabelle, *, solo_verifica=False):
    cursore.execute("SET XACT_ABORT ON; SET NOCOUNT ON;")
    presenti = {r[0] for r in cursore.execute("SELECT name FROM sys.tables WHERE schema_id=SCHEMA_ID('dbo')")}
    if (solo_verifica or presenti) and presenti != set(tabelle):
        raise ValueError("Schema dbo già occupato o incompleto. Controllare OCEL_SOURCE in SSMS.")
    verifica = bool(presenti)
    print("Verifica della copia esistente." if verifica else "Importazione in OCEL_SOURCE.")
    totale = 0
    for nome in tabelle:
        crea, inserisci, leggi = istruzioni(db, nome)
        tabella = identifica(nome)
        tipi = [c[2] for c in db.execute(f"PRAGMA table_info({tabella})")]
        if not verifica:
            cursore.execute(crea)
        attese = Counter()
        for blocco in batched(db.execute(f"SELECT * FROM {tabella}"), 1000):
            attese.update(normalizza(r, tipi) for r in blocco)
            if not verifica:
                cursore.execute(inserisci, json.dumps(blocco, ensure_ascii=False, allow_nan=False))
        copiate = Counter(normalizza(r, tipi) for r in cursore.execute(leggi))
        if attese != copiate:
            mancante = next(iter(attese - copiate), None)
            extra = next(iter(copiate - attese), None)
            raise ValueError(
                f"Dati discordanti in dbo.{nome}. Esempi di differenze:\n"
                f"Solo SQLite: {mancante!r}\nSolo SQL Server: {extra!r}"
            )
        totale += attese.total()
        print(f"dbo.{nome}: {attese.total()} righe verificate")
    return totale


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--solo-verifica", action="store_true",
                        help="Confronta la copia esistente senza inizializzare il database.")
    args = parser.parse_args()
    with closing(sqlite3.connect(DATASET.as_uri() + "?mode=ro", uri=True)) as db:
        db.execute("BEGIN")
        tabelle = controlla_sorgente(db)
        with closing(pyodbc.connect(OCEL_SOURCE, timeout=8, autocommit=False, readonly=args.solo_verifica)) as sql:
            with sql:
                totale = importa(db, sql.cursor(), tabelle, solo_verifica=args.solo_verifica)
    print(f"OCEL_SOURCE verificato: {len(tabelle)} tabelle, {totale} righe, 21008 eventi, 2000 ordini.")


if __name__ == "__main__":
    main()
