"""Acquisizione continua del replay in LOGISTICS_DWH."""

import json
from collections import defaultdict
from contextlib import closing
from itertools import batched
from pathlib import Path

import pyodbc

from broker_ocel import RAW, richiesta
from replay_ocel import utc


CONNESSIONE = (
    "DRIVER={ODBC Driver 18 for SQL Server};SERVER=localhost;DATABASE=LOGISTICS_DWH;"
    "Trusted_Connection=yes;Encrypt=yes;TrustServerCertificate=yes;"
)
SCHEMA = Path(__file__).parent / "sql" / "crea_raw.sql"

EVENTI = """
INSERT INTO raw.eventi (run_id, event_id, event_type, event_time, emission_time, broker_position)
SELECT ?, id_evento, tipo, CONVERT(datetimeoffset(0), storico),
       CONVERT(datetimeoffset(6), invio), posizione
FROM OPENJSON(CAST(? AS nvarchar(max))) WITH (
    id_evento nvarchar(128) '$[0]', tipo nvarchar(128) '$[1]',
    storico nvarchar(40) '$[2]', invio nvarchar(40) '$[3]', posizione bigint '$[4]'
)
"""
OGGETTI = """
INSERT INTO raw.oggetti (run_id, object_id, object_type)
SELECT ?, id_oggetto, tipo FROM OPENJSON(CAST(? AS nvarchar(max))) WITH (
    id_oggetto nvarchar(128) '$[0]', tipo nvarchar(128) '$[1]'
)
"""
LEGAMI = """
INSERT INTO raw.eventi_oggetti (run_id, event_id, object_id, qualifier)
SELECT ?, id_evento, id_oggetto, ruolo FROM OPENJSON(CAST(? AS nvarchar(max))) WITH (
    id_evento nvarchar(128) '$[0]', id_oggetto nvarchar(128) '$[1]', ruolo nvarchar(128) '$[2]'
)
"""
ATTRIBUTI = """
INSERT INTO raw.attributi_oggetti
    (run_id, object_id, data_variazione, campo, valore_numerico, valore_testo)
SELECT ?, oid, CONVERT(datetimeoffset(0), istante), campo, numero, testo
FROM OPENJSON(CAST(? AS nvarchar(max))) WITH (
    oid nvarchar(128) '$[0]', istante nvarchar(40) '$[1]', campo nvarchar(32) '$[2]',
    numero decimal(19,4) '$[3]', testo nvarchar(128) '$[4]'
)
"""
RELAZIONI = """
INSERT INTO raw.relazioni_oggetti (run_id, source_id, target_id, qualifier, event_id)
SELECT ?, origine, destinazione, ruolo, evento
FROM OPENJSON(CAST(? AS nvarchar(max))) WITH (
    origine nvarchar(128) '$[0]', destinazione nvarchar(128) '$[1]',
    ruolo nvarchar(128) '$[2]', evento nvarchar(128) '$[3]'
)
"""


def leggi_raw(db, run_id):
    oggetti = {oid: tipo for oid, tipo in db.execute(
        "SELECT object_id, object_type FROM raw.oggetti WHERE run_id = ?", run_id
    )}
    legami = defaultdict(list)
    for evento, oid, ruolo in db.execute(
        "SELECT event_id, object_id, qualifier FROM raw.eventi_oggetti WHERE run_id = ?", run_id
    ):
        legami[evento].append((oid, oggetti[oid], ruolo))
    eventi = {}
    for evento, tipo, storico in db.execute("""
        SELECT event_id, event_type, CONVERT(varchar(19), CAST(event_time AS datetime2(0)), 126)
               + DATENAME(TZOFFSET, event_time)
        FROM raw.eventi WHERE run_id = ?
    """, run_id):
        eventi[evento] = (tipo, utc(storico), tuple(sorted(legami[evento])))
    attributi = {
        (oid, data, campo): (numero, testo)
        for oid, data, campo, numero, testo in db.execute("""
            SELECT object_id, CONVERT(varchar(19), CAST(data_variazione AS datetime2(0)), 126)
                   + DATENAME(TZOFFSET, data_variazione), campo,
                   CONVERT(varchar(32), valore_numerico), valore_testo
            FROM raw.attributi_oggetti WHERE run_id = ?
        """, run_id)
    }
    relazioni = {
        (origine, destinazione, ruolo): eid
        for origine, destinazione, ruolo, eid in db.execute("""
            SELECT source_id, target_id, qualifier, event_id FROM raw.relazioni_oggetti WHERE run_id = ?
        """, run_id)
    }
    return eventi, oggetti, attributi, relazioni


def aggiungi(archivio, nuovi, chiave, valore):
    if chiave in archivio:
        precedente = archivio[chiave]
    else:
        precedente = nuovi.setdefault(chiave, valore)
    if precedente != valore:
        raise ValueError(f"Contenuto RAW discordante per {chiave}")


def registra(db, run_id, messaggi, eventi, oggetti, attributi, coppie):
    nuovi_eventi = {}
    nuovi_oggetti = {}
    righe = []
    legami = []
    variazioni = {}
    nuove_coppie = {}
    for m in messaggi:
        for oid, data, campo, numero, testo in m.get("attributi", []):
            aggiungi(attributi, variazioni, (oid, data, campo), (numero, testo))
        if "evento" not in m:
            continue
        eid = m["evento"]
        for coppia in m.get("legami", []):
            aggiungi(coppie, nuove_coppie, tuple(coppia), eid)
        relazioni = tuple(sorted(tuple(r) for r in m["relazioni"]))
        dati = (m["tipo"], utc(m["storico_utc"]), relazioni)
        precedente = eventi.get(eid, nuovi_eventi.get(eid))
        if precedente is not None:
            if dati != precedente:
                raise ValueError(f"Contenuto discordante per l'evento {eid} nel replay {run_id}.")
            continue
        nuovi_eventi[eid] = dati
        righe.append((eid, m["tipo"], m["storico_utc"], m.get("invio_utc"), m["posizione"]))
        for oid, tipo, ruolo in relazioni:
            if oid not in oggetti:
                nuovi_oggetti.setdefault(oid, tipo)
            if oggetti.get(oid, nuovi_oggetti.get(oid)) != tipo:
                raise ValueError(f"Tipo discordante per l'oggetto {oid}.")
            legami.append((eid, oid, ruolo))

    if not (righe or variazioni or nuove_coppie):
        return
    scritture = (
        (EVENTI, righe), (OGGETTI, list(nuovi_oggetti.items())), (LEGAMI, legami),
        (ATTRIBUTI, [(*k, *v) for k, v in variazioni.items()]),
        (RELAZIONI, [(*k, eid) for k, eid in nuove_coppie.items()]),
    )
    with db:
        for query, valori in scritture:
            if valori:
                db.execute(query, run_id, json.dumps(valori, ensure_ascii=False))
    # Il cursore e le chiavi in memoria avanzano soltanto dopo il commit.
    eventi.update(nuovi_eventi)
    oggetti.update(nuovi_oggetti)
    attributi.update(variazioni)
    coppie.update(nuove_coppie)


def consuma(indirizzo, run_id, fine):
    with closing(pyodbc.connect(CONNESSIONE, timeout=8, autocommit=False)) as db:
        with db:
            db.execute(SCHEMA.read_text(encoding="utf-8"))
            stato = leggi_raw(db, run_id)
        posizione = 0
        ultima_posizione = None
        # Con un ritardo di trasporto il marcatore finale può precedere un evento.
        while ultima_posizione is None or posizione < ultima_posizione:
            messaggi = richiesta(indirizzo, f"/{RAW}/{posizione}")
            storico = [m for m in messaggi if m.get("emissione_ns", 0) < 0]
            for blocco in batched(storico, 500):
                registra(db, run_id, blocco, *stato)
            for m in messaggi:
                if m.get("emissione_ns", 0) < 0:
                    continue
                registra(db, run_id, [m], *stato)
                if "evento" in m:
                    print(f"[RAW] {m['evento']} | {len(m['relazioni'])} relazioni evento-oggetto")
                if m.get("chiusura_ns") == fine:
                    ultima_posizione = m["posizione"]
            posizione += len(messaggi)


def verifica_raw(run_id, piano, contesto):
    with closing(pyodbc.connect(CONNESSIONE, readonly=True, timeout=8)) as db:
        eventi, oggetti, attributi, coppie = leggi_raw(db, run_id)
    attesi = {e.id: (e.tipo, e.storico, e.relazioni) for _, e in piano}
    tipi = {oid: tipo for _, e in piano for oid, tipo, _ in e.relazioni}
    if eventi != attesi or oggetti != tipi:
        raise ValueError(f"Il RAW del replay {run_id} diverge dalla sorgente.")
    variazioni = [r for righe in contesto.attributi.values() for r in righe]
    variazioni.extend(r for _, r in contesto.autonomi)
    if attributi != {r[:3]: r[3:] for r in variazioni}:
        raise ValueError(f"Attributi discordanti nel replay {run_id}.")
    if coppie != {r: eid for eid, righe in contesto.legami.items() for r in righe}:
        raise ValueError(f"Relazioni tra oggetti discordanti nel replay {run_id}.")
    totale = sum(len(e.relazioni) for _, e in piano)
    print(f"[RAW] Verificati {len(eventi)} eventi, {len(oggetti)} oggetti e {totale} relazioni.")
    print(f"[RAW] Verificati {len(attributi)} attributi e {len(coppie)} relazioni tra oggetti.")
