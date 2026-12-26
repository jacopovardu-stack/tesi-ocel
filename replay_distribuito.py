"""Avvia produttore, broker e consumer indipendenti sul tratto dimostrativo OCEL."""

import argparse
import json
import sqlite3
import subprocess
import sys
import time
from bisect import bisect_left
from collections import deque
from contextlib import ExitStack, closing, contextmanager
from datetime import datetime, timedelta, timezone
from itertools import batched
from pathlib import Path
from tempfile import TemporaryDirectory

from broker_ocel import EVENT_DRIVEN, MICRO_BATCH, MS, RAW, RitardoTrasporto, richiesta
from contesto_ocel import Contesto, carica_contesto
from replay_ocel import (
    NS, Evento, Motore, leggi_eventi, movimenti_eccezioni, normalizza_stati, numero_positivo, utc, valori_stato,
)
from riferimento_ocel import REGISTRO_SQL, RIFERIMENTO_SQL, SCHEMA_RIFERIMENTO


INIZIO = datetime(2024, 2, 20, 15, tzinfo=timezone.utc)
FATTORE_REPLAY = 60
FINESTRA_NS = 60 * NS
DURATA_NS = 2 * FINESTRA_NS
ORDINE_DEMO = "o-991728"
CONSEGNA_DEMO = "deliver_p-660995"
ARCHIVIO = Path("output_demo_sqlite/replay_distribuito.sqlite")
SERVIZIO_BASE_MS = (0, 0)
SERVIZIO_CODA_MS = (350, 850)
EVENTI_RAFFICA = 10
RITARDO_DEMO = RitardoTrasporto("fail_p-660995_273", FINESTRA_NS, 2000)
SCHEMA = """
CREATE TABLE IF NOT EXISTS esecuzioni_distribuite (
    run_id INTEGER PRIMARY KEY,
    stato TEXT NOT NULL,
    avvio_utc TEXT NOT NULL,
    termine_utc TEXT,
    inizio_log_utc TEXT NOT NULL,
    fine_log_utc TEXT NOT NULL,
    fattore_replay INTEGER NOT NULL,
    velocita REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS avanzamento (
    run_id INTEGER NOT NULL REFERENCES esecuzioni_distribuite(run_id),
    percorso TEXT NOT NULL,
    posizione INTEGER NOT NULL,
    PRIMARY KEY (run_id, percorso)
);
CREATE TABLE IF NOT EXISTS registro_eccezioni (
    run_id INTEGER NOT NULL REFERENCES esecuzioni_distribuite(run_id),
    posizione INTEGER NOT NULL,
    evento TEXT NOT NULL,
    ordine TEXT NOT NULL,
    collo TEXT NOT NULL,
    movimento TEXT NOT NULL CHECK (movimento IN ('apertura', 'chiusura')),
    storico_utc TEXT NOT NULL,
    emissione_ns INTEGER NOT NULL,
    invio_utc TEXT NOT NULL,
    scrittura_utc TEXT NOT NULL,
    PRIMARY KEY (run_id, evento, ordine, collo, movimento)
);
CREATE TABLE IF NOT EXISTS finestre_micro_batch (
    run_id INTEGER NOT NULL REFERENCES esecuzioni_distribuite(run_id),
    chiusura_ns INTEGER NOT NULL,
    posizione INTEGER NOT NULL,
    eventi INTEGER NOT NULL,
    ordini_aggiornati INTEGER NOT NULL,
    scrittura_utc TEXT NOT NULL,
    PRIMARY KEY (run_id, chiusura_ns)
);
CREATE TABLE IF NOT EXISTS eventi_micro_batch (
    run_id INTEGER NOT NULL,
    chiusura_ns INTEGER NOT NULL,
    posizione INTEGER NOT NULL,
    evento TEXT NOT NULL,
    tipo TEXT NOT NULL,
    storico_utc TEXT NOT NULL,
    emissione_ns INTEGER NOT NULL,
    FOREIGN KEY (run_id, chiusura_ns) REFERENCES finestre_micro_batch(run_id, chiusura_ns),
    PRIMARY KEY (run_id, posizione),
    UNIQUE (run_id, evento)
);
CREATE TABLE IF NOT EXISTS stato_micro_batch (
    run_id INTEGER NOT NULL,
    chiusura_ns INTEGER NOT NULL,
    ordine TEXT NOT NULL,
    previsti INTEGER NOT NULL,
    consegnati INTEGER NOT NULL,
    colli INTEGER NOT NULL,
    prima TEXT NOT NULL,
    completa TEXT NOT NULL,
    tentativi INTEGER NOT NULL,
    eccezioni INTEGER NOT NULL,
    FOREIGN KEY (run_id, chiusura_ns) REFERENCES finestre_micro_batch(run_id, chiusura_ns),
    PRIMARY KEY (run_id, chiusura_ns, ordine)
);
CREATE TABLE IF NOT EXISTS profili_broker (
    run_id INTEGER PRIMARY KEY REFERENCES esecuzioni_distribuite(run_id),
    riferimento_run_id INTEGER REFERENCES profili_broker(run_id),
    servizio_min_ms INTEGER NOT NULL,
    servizio_max_ms INTEGER NOT NULL,
    seme INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS profili_riordino (
    run_id INTEGER PRIMARY KEY REFERENCES profili_broker(run_id),
    evento_trattenuto TEXT NOT NULL,
    confine_ns INTEGER NOT NULL,
    attesa_ms INTEGER NOT NULL CHECK (attesa_ms > 0)
);
CREATE TABLE IF NOT EXISTS profili_raffica (
    run_id INTEGER PRIMARY KEY REFERENCES profili_broker(run_id),
    chiusura_ns INTEGER NOT NULL,
    numero_eventi INTEGER NOT NULL CHECK (numero_eventi > 1)
);
CREATE TABLE IF NOT EXISTS misure_latenza (
    run_id INTEGER NOT NULL REFERENCES profili_broker(run_id),
    percorso TEXT NOT NULL CHECK (percorso IN ('event-driven', 'micro-batch')),
    posizione INTEGER NOT NULL,
    evento TEXT,
    chiusura_ns INTEGER NOT NULL,
    pianificato_ns INTEGER NOT NULL,
    invio_ns INTEGER NOT NULL,
    ingresso_broker_ns INTEGER NOT NULL,
    servizio_broker_ns INTEGER NOT NULL,
    disponibile_broker_ns INTEGER NOT NULL,
    ricezione_ns INTEGER NOT NULL,
    pubblicazione_ns INTEGER,
    PRIMARY KEY (run_id, percorso, posizione),
    CHECK (pianificato_ns <= invio_ns
           AND invio_ns <= ingresso_broker_ns
           AND servizio_broker_ns >= 0
           AND ingresso_broker_ns + servizio_broker_ns <= disponibile_broker_ns
           AND disponibile_broker_ns <= ricezione_ns
           AND (pubblicazione_ns IS NULL OR ricezione_ns <= pubblicazione_ns))
);
"""
COLONNE_TRASPORTO = {
    "posizione_arrivo": "INTEGER",
    "ritardo_trasporto_ns": """INTEGER NOT NULL DEFAULT 0
        CHECK (ritardo_trasporto_ns >= 0
               AND ingresso_broker_ns + servizio_broker_ns + ritardo_trasporto_ns <= disponibile_broker_ns)""",
    "inizio_elaborazione_ns": """INTEGER
        CHECK (ricezione_ns <= inizio_elaborazione_ns
               AND (pubblicazione_ns IS NULL OR inizio_elaborazione_ns <= pubblicazione_ns))""",
}
VISTA_LATENZE = """
CREATE VIEW latenze_replay AS
SELECT run_id, percorso, posizione, evento, chiusura_ns,
       (invio_ns - pianificato_ns) / 1000000.0 AS ritardo_invio_ms,
       (ingresso_broker_ns - invio_ns) / 1000000.0 AS invio_a_broker_ms,
       (disponibile_broker_ns - ingresso_broker_ns - servizio_broker_ns - ritardo_trasporto_ns)
           / 1000000.0 AS coda_broker_ms,
       servizio_broker_ns / 1000000.0 AS servizio_broker_ms,
       (ricezione_ns - disponibile_broker_ns) / 1000000.0 AS disponibile_a_ricezione_ms,
       (pubblicazione_ns - ricezione_ns) / 1000000.0 AS ricezione_a_pubblicazione_ms,
       (pubblicazione_ns - invio_ns) / 1000000.0 AS invio_a_pubblicazione_ms,
       (pubblicazione_ns - pianificato_ns) / 1000000.0 AS pianificato_a_pubblicazione_ms,
       posizione_arrivo,
       ritardo_trasporto_ns / 1000000.0 AS ritardo_trasporto_ms,
       (inizio_elaborazione_ns - ricezione_ns) / 1000000.0 AS attesa_elaborazione_ms
FROM misure_latenza;
"""


def ora_log(istante_ns):
    return INIZIO + timedelta(microseconds=istante_ns * FATTORE_REPLAY // 1_000)


def ora_utc():
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")


@contextmanager
def apri_sorgente(database):
    if database is not None:
        with closing(sqlite3.connect(database.resolve().as_uri() + "?mode=ro", uri=True)) as db:
            yield db
        return

    try:
        import pyodbc
        from importa_ocel import CONNESSIONE
    except ModuleNotFoundError as errore:
        raise RuntimeError("Installa le dipendenze con python -m pip install -r requirements.txt") from errore
    try:
        with closing(pyodbc.connect(CONNESSIONE, readonly=True, timeout=8)) as db:
            yield db
    except pyodbc.Error as errore:
        raise RuntimeError(f"Lettura di localhost/OCEL_SOURCE fallita: {errore}") from errore


def prepara_replay(database, raw):
    fine = ora_log(DURATA_NS)
    with apri_sorgente(database) as db:
        eventi = leggi_eventi(db, sql_server=database is None)
        piano = [(tempo_replay(e.storico), e) for e in eventi if e.storico < fine]
        contesto = carica_contesto(db, piano, fine, sql_server=database is None) if raw else Contesto()
    return piano, contesto


def tempo_replay(istante):
    return ((istante - INIZIO) // timedelta(microseconds=1)) * 1_000 // FATTORE_REPLAY


def piano_log(database):
    return prepara_replay(database, False)[0]


def codifica(emissione, evento, contesto=None):
    messaggio = {
        "evento": evento.id, "tipo": evento.tipo, "storico_utc": evento.storico.isoformat(),
        "oggetto": evento.oggetto, "articoli": sorted(evento.articoli), "emissione_ns": emissione,
        "relazioni": evento.relazioni,
    }
    if contesto:
        messaggio["attributi"] = contesto.attributi.get(evento.id, [])
        messaggio["legami"] = contesto.legami.get(evento.id, [])
    return messaggio


def applica(motore, messaggio):
    evento = Evento(
        messaggio["evento"], messaggio["tipo"], utc(messaggio["storico_utc"]),
        tuple(messaggio["articoli"]), messaggio["oggetto"],
    )
    return motore.applica(evento, messaggio["emissione_ns"])


def invia_al_broker(indirizzo, invii):
    # La richiesta della raffica parte alla scadenza pianificata dell'ultimo evento.
    scadenza_ns, _ = invii[-1]
    while (residuo := scadenza_ns - time.perf_counter_ns()) > 0:
        time.sleep(residuo / NS)
    invio_utc = ora_utc()
    invio_ns = time.perf_counter_ns()
    richiesta(indirizzo, "/messaggi", [
        {**messaggio, "pianificato_ns": pianificato, "invio_ns": invio_ns, "invio_utc": invio_utc}
        for pianificato, messaggio in invii
    ])


def produci(args):
    piano, contesto = prepara_replay(args.database, args.raw)
    storico = [codifica(tempo, evento, contesto) for tempo, evento in piano if tempo < 0]
    arrivi = deque((tempo, evento) for tempo, evento in piano if tempo >= 0)
    for blocco in batched(storico, 500):
        richiesta(args.broker, "/messaggi", blocco)
    passati = [r for t, r in contesto.autonomi if t < INIZIO]
    autonomi = deque((tempo_replay(t), r) for t, r in contesto.autonomi if t >= INIZIO)
    posizione = richiesta(args.broker, "/messaggi", [{"chiusura_ns": 0, "attributi": passati}])
    scadenza = time.monotonic() + 90
    while not richiesta(args.broker, f"/pronti/{posizione}"):
        if time.monotonic() >= scadenza:
            raise RuntimeError("I consumer non hanno confermato il precaricamento.")
    print(f"[Produttore] Precaricati {len(storico)} eventi. Replay da {INIZIO:%H:%M} UTC.")
    inizio = time.perf_counter_ns()
    for fine in range(FINESTRA_NS, DURATA_NS + 1, FINESTRA_NS):
        finestra = []
        while arrivi and arrivi[0][0] < fine:
            tempo, evento = arrivi.popleft()
            finestra.append((inizio + round(tempo / args.velocita), codifica(tempo, evento, contesto)))
        numero_raffica = EVENTI_RAFFICA if args.invia_raffica and fine == FINESTRA_NS else 0
        separazione = len(finestra) - numero_raffica
        if separazione < 0:
            raise ValueError("La prima finestra non contiene abbastanza eventi per la raffica.")
        gruppi = [[invio] for invio in finestra[:separazione]]
        if numero_raffica:
            gruppi.append(finestra[separazione:])
        while autonomi and autonomi[0][0] < fine:
            tempo, riga = autonomi.popleft()
            gruppi.append([(inizio + round(tempo / args.velocita), {"attributi": [riga]})])
        for gruppo in sorted(gruppi, key=lambda g: g[-1][0]):
            invia_al_broker(args.broker, gruppo)
            if len(gruppo) > 1:
                print(f"[Produttore] Inviati {len(gruppo)} eventi insieme, prima della chiusura delle "
                      f"{ora_log(fine):%H:%M} UTC.")
        invia_al_broker(args.broker, [(inizio + round(fine / args.velocita), {"chiusura_ns": fine})])


def avanza(db, run_id, percorso, posizione):
    db.execute("""
        INSERT INTO avanzamento VALUES (?, ?, ?)
        ON CONFLICT (run_id, percorso) DO UPDATE SET posizione = excluded.posizione
    """, (run_id, percorso, posizione))


def misura(run_id, percorso, messaggio, ricezione, pubblicazione, inizio_elaborazione=None):
    chiusura = messaggio.get("chiusura_ns")
    if chiusura is None:
        chiusura = (messaggio["emissione_ns"] // FINESTRA_NS + 1) * FINESTRA_NS
    return (
        run_id, percorso, messaggio["posizione"], messaggio.get("evento"), chiusura,
        messaggio["pianificato_ns"], messaggio["invio_ns"], messaggio["ingresso_broker_ns"],
        messaggio["servizio_broker_ns"], messaggio["disponibile_broker_ns"], ricezione, pubblicazione,
        messaggio["posizione_arrivo"], messaggio.get("ritardo_trasporto_ns", 0), inizio_elaborazione,
    )


def messaggi_in_sequenza(indirizzo):
    ricevuti = 0
    prossimo = 1
    pendenti = {}
    while True:
        messaggi = richiesta(indirizzo, f"/{EVENT_DRIVEN}/{ricevuti}")
        ricezione = time.perf_counter_ns()
        ricevuti += len(messaggi)
        for messaggio in messaggi:
            posizione = messaggio["posizione"]
            if posizione > prossimo and messaggio.get("evento") == CONSEGNA_DEMO:
                print(f"[Event-driven] Consegna {CONSEGNA_DEMO} ricevuta e messa in attesa "
                      f"della posizione {prossimo}.")
            pendenti[posizione] = (messaggio, ricezione)
            while prossimo in pendenti:
                pronto, ricevuto = pendenti.pop(prossimo)
                prossimo += 1
                yield pronto, ricevuto


def consuma_eventi(args, db):
    motore = Motore()
    attive = set()
    misure = []
    for messaggio, ricezione in messaggi_in_sequenza(args.broker):
        posizione = messaggio["posizione"]
        movimenti = ()
        inizio_elaborazione = None
        if "evento" in messaggio:
            storico = messaggio["emissione_ns"] < 0
            if not storico:
                inizio_elaborazione = time.perf_counter_ns()
            cambi = applica(motore, messaggio)
            movimenti = tuple(movimenti_eccezioni(cambi, attive))
            if storico:
                continue
        with db:
            if movimenti:
                scrittura = ora_utc()
                db.executemany("INSERT INTO registro_eccezioni VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", (
                    (args.run_id, posizione, evento, ordine, collo, movimento, messaggio["storico_utc"],
                     emissione, messaggio["invio_utc"], scrittura)
                    for evento, ordine, collo, movimento, emissione in movimenti
                ))
            avanza(db, args.run_id, EVENT_DRIVEN, posizione)
        if "evento" in messaggio:
            pubblicazione = time.perf_counter_ns() if movimenti else None
            misure.append(misura(args.run_id, EVENT_DRIVEN, messaggio, ricezione,
                                 pubblicazione, inizio_elaborazione))
        for _, ordine, collo, movimento, _ in movimenti:
            if ordine == ORDINE_DEMO:
                print(f"[Event-driven] {utc(messaggio['storico_utc']):%H:%M:%S} UTC | "
                      f"{ordine} | {movimento} eccezione sul collo {collo}")
        if messaggio.get("chiusura_ns") == DURATA_NS:
            return misure


def consuma_finestre(args, db):
    motore = Motore()
    posizione = 0
    misure = []
    while True:
        lotto = richiesta(args.broker, f"/{MICRO_BATCH}/{posizione}")
        ricezione = time.perf_counter_ns()
        if not lotto:
            continue
        if any(m["posizione"] != i for i, m in enumerate(lotto, posizione + 1)):
            raise ValueError("Il broker ha consegnato un lotto con posizioni di sorgente non contigue.")
        confine = lotto[-1]
        messaggi = [m for m in lotto if "evento" in m]
        chiusura = confine["chiusura_ns"]
        stati = {}
        for messaggio in messaggi:
            for cambio in applica(motore, messaggio):
                stati[cambio.ordine] = valori_stato(cambio.stato.valori_riferimento())
        posizione = confine["posizione"]
        with db:
            db.execute("INSERT INTO finestre_micro_batch VALUES (?, ?, ?, ?, ?, ?)", (
                args.run_id, chiusura, posizione, len(messaggi), len(stati), ora_utc(),
            ))
            db.executemany("INSERT INTO stato_micro_batch VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", (
                (args.run_id, chiusura, ordine, *stato) for ordine, stato in stati.items()
            ))
            if chiusura:
                db.executemany("INSERT INTO eventi_micro_batch VALUES (?, ?, ?, ?, ?, ?, ?)", (
                    (args.run_id, chiusura, m["posizione"], m["evento"], m["tipo"], m["storico_utc"], m["emissione_ns"])
                    for m in messaggi
                ))
            avanza(db, args.run_id, MICRO_BATCH, posizione)
        if chiusura:
            pubblicazione = time.perf_counter_ns()
            misure.extend(
                misura(args.run_id, MICRO_BATCH, messaggio, ricezione, pubblicazione)
                for messaggio in (*messaggi, confine)
            )
            print(f"[Micro-batch] {ora_log(chiusura):%H:%M} UTC | "
                  f"{len(messaggi)} eventi nel lotto, {len(stati)} ordini aggiornati")
        if ORDINE_DEMO in stati:
            previsti, consegnati, *_ = stati[ORDINE_DEMO]
            print(f"[Micro-batch] {ORDINE_DEMO}: {consegnati}/{previsti} articoli consegnati")
        if chiusura == DURATA_NS:
            return misure


def verifica(archivio, run_id, piano, aggiornamenti=0):
    tempi = [tempo for tempo, _ in piano]
    dal = bisect_left(tempi, 0)
    attesi = [
        (e.id, e.tipo, e.storico.isoformat(), t, (t // FINESTRA_NS + 1) * FINESTRA_NS)
        for t, e in piano[dal:]
    ]
    acquisiti = archivio.execute("""
        SELECT evento, tipo, storico_utc, emissione_ns, chiusura_ns
        FROM eventi_micro_batch WHERE run_id = ? ORDER BY posizione
    """, (run_id,)).fetchall()
    posizione_finale = len(piano) + aggiornamenti + 1 + DURATA_NS // FINESTRA_NS
    cursori = dict(archivio.execute("SELECT percorso, posizione FROM avanzamento WHERE run_id = ?", (run_id,)))
    if acquisiti != attesi or cursori != {EVENT_DRIVEN: posizione_finale, MICRO_BATCH: posizione_finale}:
        raise ValueError("Il registro periodico o le posizioni dei consumer divergono dalla sorgente.")

    with closing(sqlite3.connect(":memory:")) as sql:
        sql.executescript(SCHEMA_RIFERIMENTO)
        sql.executemany("INSERT INTO archivio VALUES (?, ?, ?, ?, ?, ?)", (
            (i, e.id, e.tipo, e.storico.isoformat(), e.oggetto, json.dumps(e.articoli))
            for i, (_, e) in enumerate(piano, 1)
        ))
        stati = {}
        for chiusura in range(0, DURATA_NS + 1, FINESTRA_NS):
            sql.execute("UPDATE taglio SET posizione = ?", (bisect_left(tempi, chiusura),))
            stati.update({r[0]: r[1:] for r in archivio.execute("""
                SELECT ordine, previsti, consegnati, colli, prima, completa, tentativi, eccezioni
                FROM stato_micro_batch WHERE run_id = ? AND chiusura_ns = ?
            """, (run_id, chiusura))})
            if stati != normalizza_stati(sql.execute(RIFERIMENTO_SQL)):
                raise ValueError(f"Gli stati al taglio {ora_log(chiusura)} divergono dal ricalcolo SQL.")
        in_finestra = {e.id for _, e in piano[dal:]}
        attesi_movimenti = {r for r in sql.execute(REGISTRO_SQL) if r[0] in in_finestra}
    registro = set(archivio.execute("""
        SELECT evento, ordine, collo, movimento FROM registro_eccezioni WHERE run_id = ?
    """, (run_id,)))
    if registro != attesi_movimenti:
        raise ValueError("I movimenti delle eccezioni divergono dal ricalcolo SQL.")
    misure = {r[0]: r[1:] for r in archivio.execute("""
        SELECT percorso, COUNT(evento), COUNT(*) - COUNT(evento), COUNT(pubblicazione_ns)
        FROM misure_latenza WHERE run_id = ? GROUP BY percorso
    """, (run_id,))}
    eventi_avvisati = len({r[0] for r in registro})
    finestre = DURATA_NS // FINESTRA_NS
    if (misure.get(EVENT_DRIVEN, (0, 0, 0)) != (len(attesi), 0, eventi_avvisati)
            or misure.get(MICRO_BATCH) != (len(attesi), finestre, len(attesi) + finestre)):
        raise ValueError("Le misure sono incomplete per gli eventi, i lotti o le pubblicazioni.")
    print(f"[Verifica SQL] {len(stati)} stati finali e {len(registro)} movimenti nel tratto. "
          f"Riconciliati {len(acquisiti)} eventi dei lotti.")


def apri_archivio(percorso):
    db = sqlite3.connect(percorso, timeout=30)
    db.execute("PRAGMA foreign_keys = ON")
    return db


def configura_archivio(db, percorso):
    tabelle = {riga[0] for riga in db.execute("SELECT name FROM sqlite_schema WHERE type = 'table'")}
    if tabelle and tabelle.isdisjoint({"esecuzioni_distribuite", "esecuzioni_consuntivo"}):
        raise ValueError(f"L'archivio contiene tabelle estranee al progetto OCEL: {percorso}")
    with db:
        db.executescript("BEGIN IMMEDIATE;\n" + SCHEMA)
        presenti = {riga[1] for riga in db.execute("PRAGMA table_info(misure_latenza)")}
        mancanti = COLONNE_TRASPORTO.keys() - presenti
        for nome, definizione in COLONNE_TRASPORTO.items():
            if nome in mancanti:
                db.execute(f"ALTER TABLE misure_latenza ADD COLUMN {nome} {definizione}")
        if mancanti or not db.execute("SELECT 1 FROM sqlite_schema WHERE type = 'view' "
                                      "AND name = 'latenze_replay'").fetchone():
            db.execute("DROP VIEW IF EXISTS latenze_replay")
            db.execute(VISTA_LATENZE)


def termina(processo):
    if processo.poll() is None:
        processo.terminate()
        processo.wait()


def esegui_processi(args, run_id, servizio_ms, attesa_coda_s, *, ritardo, raffica):
    percorso = Path(__file__).resolve()
    # Su Windows avvia il binario Python direttamente per gestire il PID del servizio.
    python = getattr(sys, "_base_executable", sys.executable)
    with ExitStack() as risorse:
        cartella_misure = Path(risorse.enter_context(TemporaryDirectory(prefix="ocel-misure-")))
        comando_broker = [
            python, "-u", str(percorso.with_name("broker_ocel.py")), "--seme", str(args.seme),
            "--servizio-ms", *map(str, servizio_ms),
        ]
        if args.raw:
            comando_broker.append("--raw")
        if ritardo:
            comando_broker.extend(("--trattieni", ritardo.evento, str(ritardo.confine_ns), str(ritardo.attesa_ms)))
        broker = subprocess.Popen(comando_broker, stdout=subprocess.PIPE, text=True)
        risorse.callback(termina, broker)
        risorse.callback(broker.stdout.close)
        indirizzo = broker.stdout.readline().strip()
        if not indirizzo.startswith("http://127.0.0.1:"):
            raise RuntimeError("Il broker non ha comunicato il proprio indirizzo.")
        comando = [
            python, "-u", str(percorso), "--broker", indirizzo, "--run-id", str(run_id),
            "--archivio", str(args.archivio),
            "--velocita", str(args.velocita),
        ]
        file_misure = {ruolo: cartella_misure / f"{ruolo}.json" for ruolo in (EVENT_DRIVEN, MICRO_BATCH)}
        processi = {}
        if args.raw:
            processo_raw = subprocess.Popen([
                sys.executable, "-u", str(percorso), "--broker", indirizzo,
                "--run-id", str(run_id), "--ruolo", RAW,
            ])
            risorse.callback(termina, processo_raw)
            processi[RAW] = processo_raw
        for ruolo, file in file_misure.items():
            processo = subprocess.Popen([*comando, "--ruolo", ruolo, "--file-misure", str(file)])
            risorse.callback(termina, processo)
            processi[ruolo] = processo
        # Il produttore usa il driver ODBC installato nell'ambiente del chiamante.
        comando_produttore = [sys.executable, "-u", str(percorso), "--ruolo", "produttore",
                              "--broker", indirizzo, "--velocita", str(args.velocita)]
        if args.database is not None:
            comando_produttore.extend(["--database", str(args.database)])
        if args.raw:
            comando_produttore.append("--raw")
        if raffica:
            comando_produttore.append("--invia-raffica")
        prod = subprocess.Popen(comando_produttore)
        risorse.callback(termina, prod)
        processi["produttore"] = prod
        processi_attivi = ", ".join(f"{ruolo} PID {p.pid}" for ruolo, p in processi.items())
        print(f"Broker {indirizzo} (PID {broker.pid}), {processi_attivi}", flush=True)
        scadenza = time.monotonic() + DURATA_NS / NS / args.velocita + attesa_coda_s + 90
        while processi:
            if broker.poll() is not None or time.monotonic() > scadenza:
                raise RuntimeError("Replay interrotto per arresto del broker o superamento del tempo massimo.")
            for ruolo, processo in list(processi.items()):
                esito = processo.poll()
                if esito is None:
                    continue
                if esito != 0:
                    raise RuntimeError(f"Processo {ruolo} terminato con codice {esito}.")
                del processi[ruolo]
            if processi:
                time.sleep(0.1)
        return [
            misura for file in file_misure.values()
            for misura in json.loads(file.read_text(encoding="utf-8"))
        ]


def verifica_riordino(db, run_id, ritardo):
    eventi = {r[0]: r[1:] for r in db.execute("""
        SELECT evento, posizione, posizione_arrivo, disponibile_broker_ns, ricezione_ns,
               inizio_elaborazione_ns, pubblicazione_ns
        FROM misure_latenza WHERE run_id = ? AND percorso = ? AND evento IN (?, ?)
    """, (run_id, EVENT_DRIVEN, ritardo.evento, CONSEGNA_DEMO))}
    lotto = db.execute("""
        SELECT posizione, posizione_arrivo, pianificato_ns, ricezione_ns, pubblicazione_ns
        FROM misure_latenza WHERE run_id = ? AND percorso = ? AND chiusura_ns = ? AND evento IS NULL
    """, (run_id, MICRO_BATCH, ritardo.confine_ns)).fetchone()
    if len(eventi) != 2 or not lotto:
        raise ValueError("Mancano le misure del tentativo, della consegna o del lotto.")
    fallimento, arrivo_fallimento, disponibile_fallimento, ricevuto_fallimento, _, scritto_fallimento = (
        eventi[ritardo.evento]
    )
    consegna, arrivo_consegna, _, ricevuta_consegna, avvio_consegna, scritta_consegna = eventi[CONSEGNA_DEMO]
    confine, arrivo_confine, scadenza_lotto, ricevuto_lotto, scritto_lotto = lotto
    if not (fallimento < consegna < confine and arrivo_consegna < arrivo_confine < arrivo_fallimento):
        raise ValueError("Il broker non ha consegnato i messaggi nell'ordine previsto dalla perturbazione.")
    if not (scritto_fallimento <= avvio_consegna <= scritta_consegna
            and ricevuto_fallimento <= avvio_consegna and disponibile_fallimento <= ricevuto_lotto):
        raise ValueError("La sequenza di elaborazione o le misure del lotto sono incoerenti.")
    attesa = (avvio_consegna - ricevuta_consegna) / MS
    ritardo_lotto = (scritto_lotto - scadenza_lotto) / MS
    print(f"[Riordino] Arrivo broker: consegna, confine delle {ora_log(ritardo.confine_ns):%H:%M} UTC, fallimento.")
    print(f"[Riordino] Consegna trattenuta dal consumer per {attesa:.0f} ms prima di elaborarla.")
    print(f"[Riordino] Lotto completo pubblicato {ritardo_lotto:.0f} ms dopo la scadenza.")


def verifica_raffica(db, run_id, riferimento_run_id):
    invii = db.execute("""
        SELECT invio_ns, ingresso_broker_ns FROM misure_latenza
        WHERE run_id = ? AND percorso = ? AND chiusura_ns = ? AND evento IS NOT NULL
        ORDER BY posizione DESC LIMIT ?
    """, (run_id, EVENT_DRIVEN, FINESTRA_NS, EVENTI_RAFFICA)).fetchall()
    if len(invii) != EVENTI_RAFFICA or len(set(invii)) != 1:
        raise ValueError("Le misure non confermano un unico invio e ingresso al broker per tutta la raffica.")
    riferimento, raffica = [
        db.execute("""
            SELECT evento, servizio_broker_ns FROM misure_latenza
            WHERE run_id = ? AND percorso = ? AND evento IS NOT NULL ORDER BY posizione
        """, (prova, EVENT_DRIVEN)).fetchall()
        for prova in (riferimento_run_id, run_id)
    ]
    if riferimento != raffica:
        raise ValueError("Gli eventi o i tempi di servizio differiscono tra le due prove FIFO.")
    print(f"[Raffica] Verificati {EVENTI_RAFFICA} eventi con lo stesso istante di ingresso al broker.")


def esegui(db, args, piano, servizio_ms, *, riferimento_run_id=None, ritardo=None, raffica=False):
    with db:
        run_id = db.execute("""
            INSERT INTO esecuzioni_distribuite (
                stato, avvio_utc, inizio_log_utc, fine_log_utc, fattore_replay, velocita
            ) VALUES ('in_corso', ?, ?, ?, ?, ?)
        """, (ora_utc(), INIZIO.isoformat(), ora_log(DURATA_NS).isoformat(),
              FATTORE_REPLAY, args.velocita)).lastrowid
        db.execute("INSERT INTO profili_broker VALUES (?, ?, ?, ?, ?)",
                   (run_id, riferimento_run_id, *servizio_ms, args.seme))
        if ritardo:
            db.execute("INSERT INTO profili_riordino VALUES (?, ?, ?, ?)",
                       (run_id, ritardo.evento, ritardo.confine_ns, ritardo.attesa_ms))
        if raffica:
            db.execute("INSERT INTO profili_raffica VALUES (?, ?, ?)", (run_id, FINESTRA_NS, EVENTI_RAFFICA))
    stato = "errore"
    try:
        print(f"Esecuzione {run_id} | {args.archivio}")
        print(f"Replay {FATTORE_REPLAY}x. Ogni ora del log dura "
              f"{FINESTRA_NS / NS / args.velocita:g} secondi a schermo.", flush=True)
        if servizio_ms[1]:
            print(f"[Broker] Coda FIFO con servizio {servizio_ms[0]}-{servizio_ms[1]} ms per evento "
                  f"e seme {args.seme}.", flush=True)
        attesa_coda_s = sum(t >= 0 for t, _ in piano) * servizio_ms[1] * MS / NS
        if ritardo:
            attesa_coda_s += ritardo.attesa_ms * MS / NS
            print(f"[Broker] Trattiene {ritardo.evento} fino a {ritardo.attesa_ms} ms dopo il marcatore "
                  f"delle {ora_log(ritardo.confine_ns):%H:%M} UTC.", flush=True)
        misure = esegui_processi(args, run_id, servizio_ms, attesa_coda_s, ritardo=ritardo, raffica=raffica)
        # Le scritture di misura arrivano dopo il completamento di entrambi i consumer.
        with db:
            db.executemany("""
                INSERT INTO misure_latenza (
                    run_id, percorso, posizione, evento, chiusura_ns, pianificato_ns, invio_ns,
                    ingresso_broker_ns, servizio_broker_ns, disponibile_broker_ns, ricezione_ns, pubblicazione_ns,
                    posizione_arrivo, ritardo_trasporto_ns, inizio_elaborazione_ns
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, misure)
        verifica(db, run_id, piano, sum(t >= INIZIO for t, _ in args.contesto.autonomi))
        if args.raw:
            from raw_ocel import verifica_raw
            verifica_raw(run_id, piano, args.contesto)
        if ritardo:
            verifica_riordino(db, run_id, ritardo)
        if raffica:
            verifica_raffica(db, run_id, riferimento_run_id)
        stato = "completata"
    except KeyboardInterrupt:
        stato = "interrotta"
        raise
    finally:
        with db:
            db.execute("""
                UPDATE esecuzioni_distribuite SET stato = ?, termine_utc = ? WHERE run_id = ?
            """, (stato, ora_utc(), run_id))
    return run_id


def stampa_confronto(db, prove):
    for run_id, scenario in prove:
        eventi, accodati, attesa_massima = db.execute("""
            SELECT COUNT(*), COALESCE(SUM(coda_broker_ms > 0), 0), COALESCE(MAX(coda_broker_ms), 0)
            FROM latenze_replay WHERE run_id = ? AND percorso = ? AND evento IS NOT NULL
        """, (run_id, EVENT_DRIVEN)).fetchone()
        print(f"[Latenze reali] Run {run_id}, {scenario}, {accodati} eventi su {eventi} in attesa in coda. "
              f"Attesa massima {attesa_massima:.0f} ms.")
        for movimento, coda, servizio, avviso, anticipo in db.execute("""
            SELECT r.movimento, e.coda_broker_ms, e.servizio_broker_ms, e.invio_a_pubblicazione_ms,
                   m.invio_a_pubblicazione_ms - e.invio_a_pubblicazione_ms
            FROM registro_eccezioni r
            JOIN latenze_replay e ON e.run_id = r.run_id AND e.posizione = r.posizione AND e.percorso = ?
            JOIN latenze_replay m ON m.run_id = r.run_id AND m.posizione = r.posizione AND m.percorso = ?
            WHERE r.run_id = ? AND r.ordine = ? ORDER BY r.posizione
        """, (EVENT_DRIVEN, MICRO_BATCH, run_id, ORDINE_DEMO)):
            print(f"  {movimento}: coda {coda:.0f} ms, servizio {servizio:.0f} ms, "
                  f"avviso dopo {avviso:.0f} ms, anticipo sul lotto {anticipo:.0f} ms")
        for chiusura, ritardo in db.execute("""
            SELECT chiusura_ns, pianificato_a_pubblicazione_ms FROM latenze_replay
            WHERE run_id = ? AND percorso = ? AND evento IS NULL ORDER BY chiusura_ns
        """, (run_id, MICRO_BATCH)):
            print(f"  lotto delle {ora_log(chiusura):%H:%M} UTC pubblicato {ritardo:.0f} ms dopo il confine previsto")


def avvia(args):
    args.archivio = args.archivio.resolve()
    if args.database is not None:
        args.database = args.database.resolve(strict=True)
        if args.archivio == args.database or (args.archivio.exists() and args.database.samefile(args.archivio)):
            raise ValueError("Il database OCEL e l'archivio operativo devono essere distinti.")
    print(f"Sorgente: {args.database or 'SQL Server localhost/OCEL_SOURCE'}", flush=True)
    piano, args.contesto = prepara_replay(args.database, args.raw)
    if args.confronta_raffica and sum(0 <= t < FINESTRA_NS for t, _ in piano) < EVENTI_RAFFICA:
        raise ValueError(f"La prima finestra deve contenere almeno {EVENTI_RAFFICA} eventi per la prova.")
    ritardo = RITARDO_DEMO if args.fuori_ordine else None
    if ritardo:
        eventi_finestra = {e.id: i for i, (t, e) in enumerate(piano) if 0 <= t < ritardo.confine_ns}
        posizione_fallimento = eventi_finestra.get(ritardo.evento)
        posizione_consegna = eventi_finestra.get(CONSEGNA_DEMO)
        if posizione_fallimento is None or posizione_consegna is None or posizione_fallimento >= posizione_consegna:
            raise ValueError("Il tratto OCEL deve contenere il tentativo fallito seguito dalla consegna del collo dimostrativo.")
    args.archivio.parent.mkdir(parents=True, exist_ok=True)
    with closing(apri_archivio(args.archivio)) as db:
        configura_archivio(db, args.archivio)
        if args.confronta_raffica:
            riferimento = esegui(db, args, piano, SERVIZIO_CODA_MS)
            carico = esegui(db, args, piano, SERVIZIO_CODA_MS, riferimento_run_id=riferimento, raffica=True)
            stampa_confronto(db, ((riferimento, "FIFO a invii distribuiti"), (carico, "FIFO con raffica")))
        elif args.confronta_latenza:
            base = esegui(db, args, piano, SERVIZIO_BASE_MS)
            carico = esegui(db, args, piano, SERVIZIO_CODA_MS, riferimento_run_id=base)
            stampa_confronto(db, ((base, "base"), (carico, "coda FIFO")))
        else:
            esegui(db, args, piano, SERVIZIO_BASE_MS, ritardo=ritardo)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", type=Path,
                        help="File SQLite per il confronto locale. Di default legge SQL Server OCEL_SOURCE.")
    parser.add_argument("--archivio", type=Path, default=ARCHIVIO, help="Archivio SQLite riutilizzato fra le prove.")
    parser.add_argument("--velocita", type=numero_positivo, default=2.0,
                        help="Moltiplicatore delle attese del replay (default 2).")
    scenari = parser.add_mutually_exclusive_group()
    scenari.add_argument("--confronta-latenza", action="store_true",
                         help="Ripete lo stesso tratto con una coda FIFO a tempi di servizio simulati.")
    scenari.add_argument("--confronta-raffica", action="store_true",
                         help="Confronta l'invio distribuito con una raffica degli ultimi dieci eventi della prima finestra.")
    scenari.add_argument("--fuori-ordine", action="store_true",
                         help="Ritarda il tentativo di consegna fallito oltre il marcatore delle 16:00 UTC.")
    parser.add_argument("--seme", type=int, default=42, help="Seme dei tempi di servizio simulati (default 42).")
    parser.add_argument("--raw", action="store_true", help="Acquisizione continua in LOGISTICS_DWH.raw.")
    parser.add_argument("--ruolo", choices=("produttore", EVENT_DRIVEN, MICRO_BATCH, RAW), help=argparse.SUPPRESS)
    parser.add_argument("--broker", help=argparse.SUPPRESS)
    parser.add_argument("--run-id", type=int, help=argparse.SUPPRESS)
    parser.add_argument("--file-misure", type=Path, help=argparse.SUPPRESS)
    parser.add_argument("--invia-raffica", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    try:
        if args.ruolo is None:
            avvia(args)
        elif args.ruolo == "produttore":
            produci(args)
        elif args.ruolo == RAW:
            from raw_ocel import consuma
            consuma(args.broker, args.run_id, DURATA_NS)
        else:
            consuma = consuma_eventi if args.ruolo == EVENT_DRIVEN else consuma_finestre
            with closing(apri_archivio(args.archivio)) as db:
                misure = consuma(args, db)
            args.file_misure.write_text(json.dumps(misure), encoding="utf-8")
    except KeyboardInterrupt:
        parser.exit(130, "Replay interrotto. Le transazioni confermate sono consultabili.\n")
    except (OSError, sqlite3.Error, ValueError, RuntimeError, OverflowError) as errore:
        parser.exit(1, f"Errore nel replay distribuito: {errore}\n")


if __name__ == "__main__":
    main()
