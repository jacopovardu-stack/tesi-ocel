"""Collaudo TCP, verifica sorgente, replay RAW e pubblicazione DWH riconciliata."""

import argparse
import sqlite3
from datetime import datetime, timedelta
from contextlib import closing

import pyodbc

import importa_ocel
import replay_distribuito as replay
from ocel import DATASET, OCEL_SOURCE, PORTA, SQL
from ocel.risultati import esegui_script


def script(nome):
    return (SQL / nome).read_text(encoding="utf-8")


def connessione(db, nome):
    r = db.execute("""
        SELECT DB_NAME(), net_transport, local_tcp_port, auth_scheme, encrypt_option
        FROM sys.dm_exec_connections WHERE session_id=@@SPID
    """).fetchone()
    if not r or tuple(r[:3]) != (nome, "TCP", PORTA) or r[4] != "TRUE":
        raise ValueError(f"Connessione inattesa a {nome}: {r}")
    print(f"{nome} | TCP {r[2]} | {r[3]} | cifratura attiva")


def verifica():
    with closing(pyodbc.connect(OCEL_SOURCE, timeout=10, readonly=True)) as src:
        connessione(src, "OCEL_SOURCE")
        with closing(sqlite3.connect(DATASET.as_uri() + "?mode=ro", uri=True)) as originale:
            originale.execute("BEGIN")
            tabelle = importa_ocel.controlla_sorgente(originale)
            totale = importa_ocel.importa(originale, src.cursor(), tabelle, solo_verifica=True)
            print(f"Sorgente verificata: {len(tabelle)} tabelle, {totale} righe.")
    with closing(replay.apri_archivio()) as db:
        connessione(db, "LOGISTICS_DWH")
        for schema, n in db.execute("""
            SELECT SCHEMA_NAME(schema_id), COUNT(*) FROM sys.tables GROUP BY schema_id
        """):
            print(f"Schema {schema}: {n} tabelle")


def pubblica(run):
    with closing(replay.apri_archivio()) as db, db:
        connessione(db, "LOGISTICS_DWH")
        db.execute("SET XACT_ABORT ON; SET NOCOUNT ON;")
        profilo = db.execute("""
            SELECT CONVERT(varchar(40), r.inizio_log_utc, 127),
                   CONVERT(varchar(40), r.fine_log_utc, 127), r.fattore_replay
            FROM replay.esecuzioni_distribuite r JOIN replay.configurazioni c ON c.run_id=r.run_id
            WHERE r.run_id=? AND r.stato='completata' AND c.usa_raw=1
        """, run).fetchone()
        if not profilo:
            raise ValueError("Serve un replay completato con --raw e metadati.")
        esegui_script(db, "crea_consuntivo.sql")
        calendario, = esegui_script(db, "crea_dwh.sql", colonne=3)
        if calendario[0] != 731 or str(calendario[1]) != "2023-01-01" or str(calendario[2]) != "2024-12-31":
            raise ValueError(f"Calendario inatteso: {calendario}")
        db.execute("""
            SELECT TOP (0) run_id,ordine,cliente,fino_a_utc,inserimento_utc,conferma_utc,
                pagamento_utc,prima_consegna_utc,consegna_completa_utc,articoli_previsti,
                articoli_consegnati,colli,tentativi_falliti,eccezioni_aperte
            INTO #attesi FROM dwh.FactOrdini
        """).close()
        db.execute("CREATE TABLE #taglio (chiusura_ns bigint, fine_log_utc datetimeoffset(6))")
        db.execute("""
            IF OBJECT_ID(N'dwh.verifiche_ordini', N'U') IS NULL
            CREATE TABLE dwh.verifiche_ordini (
                run_id bigint REFERENCES replay.esecuzioni_distribuite(run_id),
                chiusura_ns bigint NOT NULL,
                id_consuntivo bigint NOT NULL REFERENCES batch.esecuzioni_consuntivo(id_consuntivo),
                PRIMARY KEY (run_id, chiusura_ns)
            )
        """)
        inizio, fine = map(datetime.fromisoformat, profilo[:2])
        finestre = db.execute("""
            SELECT chiusura_ns FROM replay.finestre_micro_batch
            WHERE run_id=? AND chiusura_ns>0 ORDER BY chiusura_ns
        """, run).fetchall()
        if not finestre:
            raise ValueError("Nessuna finestra disponibile.")
        for (ns,) in finestre:
            istante = inizio + timedelta(microseconds=(ns * profilo[2] + 500) // 1000)
            if istante > fine:
                raise ValueError("Finestra oltre la fine del replay.")
            taglio = istante.isoformat()
            print(f"Verifica DWH | replay {run} | taglio {taglio}")
            db.execute("DELETE FROM #attesi; DELETE FROM #taglio;")
            db.execute("INSERT INTO #taglio VALUES (?,CONVERT(datetimeoffset(6),?))", ns, taglio)
            esegui_script(db, "stato_fact.sql", run)
            precedente = db.execute("""
                SELECT b.id_consuntivo,b.ordini FROM dwh.verifiche_ordini v WITH (UPDLOCK,HOLDLOCK)
                JOIN batch.esecuzioni_consuntivo b ON b.id_consuntivo=v.id_consuntivo
                WHERE v.run_id=? AND v.chiusura_ns=? AND b.fino_a_utc=(SELECT fine_log_utc FROM #taglio)
            """, run, ns).fetchone()
            if precedente:
                batch, n = precedente
            else:
                (batch, n), = esegui_script(db, "consuntivo_ordini.sql", taglio, colonne=2)
            stati = dict(esegui_script(db, "pubblica_fact.sql", run, batch, colonne=2))
            if sum(stati.values()) != n or not n:
                raise ValueError("Conteggio finale discordante.")
            if not precedente:
                db.execute("INSERT INTO dwh.verifiche_ordini VALUES (?,?,?)", run, ns, batch)
            print(f"Taglio {taglio} | {n} ordini riconciliati | consuntivo {batch}")
        if istante != fine:
            raise ValueError("Manca la chiusura finale.")
    print(f"OK | replay {run} | consuntivo {batch} | taglio {taglio}")
    print(f"DimData: 731 giorni | FactOrdini: {n} ordini | {stati} | differenze: 0")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--riprendi", type=int, help="Usa una prova RAW completata senza ripetere il replay.")
    parser.add_argument("--replica", type=int, default=1)
    args = parser.parse_args()
    fase = "verifica"
    try:
        verifica()
        run = args.riprendi
        if run is None:
            fase = "replay"
            piano = replay.parametri().parse_args(["--raw", "--replica", str(args.replica)])
            replay.configura(piano)
            run = replay.avvia(piano)
        fase = f"DWH (per riprovare aggiungere --riprendi {run})"
        pubblica(run)
    except (OSError, sqlite3.Error, pyodbc.Error, ValueError, RuntimeError) as err:
        parser.exit(1, f"Errore in {fase}: {err}\n")


if __name__ == "__main__":
    main()
