"""Avvia produttore, broker e consumer indipendenti su un intervallo del log OCEL."""

import argparse
import json
import math
import sqlite3
import hashlib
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

import pyodbc

from ocel import LOGISTICS_DWH, OCEL_SOURCE, SERVER, RADICE, SQL, ops, raw
from ocel.broker import DISTRIBUZIONI, PROFILI, ritardi_ns, risorse_processo
from ocel.broker import NS, EVENT_DRIVEN, MICRO_BATCH, MS, RitardoTrasporto, richiesta
from ocel.contesto import Contesto, carica_contesto
from ocel.motore import (
    CONSEGNA, FALLIMENTO, Evento, Motore, leggi_eventi, normalizza_stati, utc,
)


INIZIO_DEMO = datetime(2024, 2, 20, 15, tzinfo=timezone.utc)
FATTORE_REPLAY = 60
FINE_DEMO = INIZIO_DEMO + timedelta(hours=2)
CONTROLLO_SQLITE = SQL / "verifiche" / "verifica_replay.sqlite.sql"
SERVIZIO_BASE_MS = (0, 0)
SERVIZIO_CODA_MS = (350, 850)
EVENTI_RAFFICA = 10


def data_utc(testo):
    istante = datetime.fromisoformat(testo)
    if istante.tzinfo is None or istante.microsecond:
        raise argparse.ArgumentTypeError("usare ISO 8601 con fuso e secondi interi, es. 2024-02-20T15:00:00Z")
    return istante.astimezone(timezone.utc)


# La scala temporale governa il calendario degli invii. Le durate osservate sul PC restano reali.
def configura(args):
    # Ogni processo esegue un solo piano temporale, condiviso tramite la CLI.
    global INIZIO, FINESTRA_NS, DURATA_NS
    if args.fuori_ordine and args.trasporto != "baseline":
        raise ValueError("--fuori-ordine è un caso deterministico separato dal trasporto casuale.")
    if args.eventi_raffica < 2 or not 0 <= args.ogni_finestre <= 2147483647:
        raise ValueError("Servono almeno due eventi e una frequenza non negativa entro il limite INT.")
    if not (args.confronta_raffica or args.invia_raffica) and (
            args.eventi_raffica != EVENTI_RAFFICA or args.ogni_finestre):
        raise ValueError("Dimensione e frequenza richiedono --confronta-raffica.")
    args.accelerazione = FATTORE_REPLAY * args.velocita
    args.divisore = args.accelerazione if args.modalita_temporale == "proporzionale" else 1
    if args.replica < 1:
        raise ValueError("Replica non valida.")
    if args.fine <= args.inizio or args.finestra_minuti <= 0:
        raise ValueError("La fine deve seguire l'inizio e la finestra deve essere positiva.")
    if args.servizio_ms is not None:
        minimo, massimo = args.servizio_ms
        if not 0 <= minimo <= massimo or args.fuori_ordine:
            raise ValueError("Usare 0 <= MIN <= MAX senza --fuori-ordine.")
    INIZIO = args.inizio
    FINESTRA_NS = args.finestra_minuti * NS
    DURATA_NS = tempo_replay(args.fine)


def chiusura_evento(tempo):
    return min((tempo // FINESTRA_NS + 1) * FINESTRA_NS, DURATA_NS)


def numero_finestre():
    return (DURATA_NS + FINESTRA_NS - 1) // FINESTRA_NS


def chiusure():
    yield from range(FINESTRA_NS, DURATA_NS, FINESTRA_NS)
    yield DURATA_NS


def ora_log(istante_ns):
    return INIZIO + timedelta(microseconds=(istante_ns * FATTORE_REPLAY + 500) // 1_000)


def ora_utc():
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")


@contextmanager
def apri_sorgente():
    try:
        with closing(pyodbc.connect(OCEL_SOURCE, readonly=True, timeout=8)) as db:
            yield db
    except pyodbc.Error as errore:
        raise RuntimeError(f"Lettura di {SERVER}/OCEL_SOURCE fallita: {errore}") from errore


def prepara_replay(raw):
    fine = ora_log(DURATA_NS)
    with apri_sorgente() as db:
        eventi = leggi_eventi(db)
        piano = [(tempo_replay(e.storico), e) for e in eventi if e.storico < fine]
        contesto = carica_contesto(db, piano, fine) if raw else Contesto()
    return piano, contesto


def tempo_replay(istante):
    return ((istante - INIZIO) // timedelta(microseconds=1)) * 1_000 // FATTORE_REPLAY


def codifica(emissione, evento, contesto):
    return {
        "evento": evento.id, "tipo": evento.tipo, "storico_utc": evento.storico.isoformat(),
        "oggetto": evento.oggetto, "articoli": evento.articoli, "emissione_ns": emissione,
        "relazioni": evento.relazioni,
        "attributi": contesto.attributi.get(evento.id, []),
        "legami": contesto.legami.get(evento.id, []),
    }


def applica(motore, messaggio):
    evento = Evento(
        messaggio["evento"], messaggio["tipo"], utc(messaggio["storico_utc"]),
        tuple(messaggio["articoli"]), messaggio["oggetto"],
    )
    return motore.applica(evento)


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


def finestre_raffica(confini, ogni):
    # La prima finestra è sempre inclusa. Zero conserva la prova storica.
    return tuple(t for i, t in enumerate(confini) if i == 0 or (ogni and i % ogni == 0))


# Il passato inizializza lo stato. Solo il tratto successivo al precaricamento serve a misurare le latenze.
def produci(args):
    piano, contesto = prepara_replay(args.raw)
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
    print(f"[Produttore] Precaricati {len(storico)} eventi. Replay da {INIZIO:%Y-%m-%d %H:%M:%S} UTC.")
    inizio = time.perf_counter_ns()
    selezionate = set(finestre_raffica(chiusure(), args.ogni_finestre)) if args.invia_raffica else set()
    for fine in chiusure():
        finestra = []
        while arrivi and arrivi[0][0] < fine:
            tempo, evento = arrivi.popleft()
            finestra.append((inizio + round(tempo / args.velocita), codifica(tempo, evento, contesto)))
        numero_raffica = args.eventi_raffica if fine in selezionate else 0
        separazione = len(finestra) - numero_raffica
        if separazione < 0:
            raise ValueError("La finestra non contiene abbastanza eventi per la raffica.")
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
        UPDATE replay.avanzamento SET posizione = ? WHERE run_id = ? AND percorso = ?
    """, (posizione, run_id, percorso))


# Distinguere il ritardo già accumulato alla partenza dal tempo trascorso fra invio e pubblicazione.
def misura(run_id, percorso, messaggio, ricezione, pubblicazione, inizio_elaborazione=None):
    chiusura = messaggio.get("chiusura_ns")
    if chiusura is None:
        chiusura = chiusura_evento(messaggio["emissione_ns"])
    return (
        run_id, percorso, messaggio["posizione"], messaggio.get("evento"), chiusura,
        messaggio["pianificato_ns"], messaggio["invio_ns"], messaggio["ingresso_broker_ns"],
        messaggio["servizio_broker_ns"], messaggio["disponibile_broker_ns"], ricezione, pubblicazione,
        messaggio["posizione_arrivo"], messaggio.get("ritardo_trasporto_ns", 0), inizio_elaborazione,
    )


# Il cursore di ricezione conta gli arrivi. La posizione da elaborare avanza solo quando non ci sono buchi.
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
            if posizione > prossimo and messaggio.get("tipo") == CONSEGNA:
                print(f"[Event-driven] Consegna {messaggio['evento']} ricevuta e messa in attesa "
                      f"della posizione {prossimo}.")
            pendenti[posizione] = (messaggio, ricezione)
            while prossimo in pendenti:
                pronto, ricevuto = pendenti.pop(prossimo)
                prossimo += 1
                yield pronto, ricevuto


def precarica(messaggi, motore, db, run_id, stato_raw):
    # Il produttore attende il marcatore iniziale prima di emettere eventi live.
    blocco = []
    for messaggio, _ in messaggi:
        if messaggio.get("chiusura_ns") == 0:
            if stato_raw is not None:
                raw.registra(db, run_id, [*blocco, messaggio], *stato_raw)
            with db:
                avanza(db, run_id, EVENT_DRIVEN, messaggio["posizione"])
                if stato_raw is not None:
                    ops.ricostruisci(db, run_id)
            return
        if messaggio["emissione_ns"] >= 0:
            raise ValueError("Evento live prima della chiusura del precaricamento.")
        applica(motore, messaggio)
        if stato_raw is not None:
            blocco.append(messaggio)
            if len(blocco) == 500:
                raw.registra(db, run_id, blocco, *stato_raw)
                blocco.clear()
    raise ValueError("Precaricamento incompleto.")


def pubblica(db, args, messaggio, movimenti):
    # La posizione avanza nella stessa transazione delle proiezioni operative.
    posizione = messaggio["posizione"]
    with db:
        avanza(db, args.run_id, EVENT_DRIVEN, posizione)
        aggiornato = args.raw and ops.aggiorna(db, args.run_id, messaggio)
        if movimenti:
            scrittura = ora_utc()
            db.cursor().executemany("INSERT INTO replay.registro_eccezioni VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", (
                (args.run_id, posizione, messaggio["evento"], cambio.ordine, messaggio["oggetto"],
                 cambio.movimento, messaggio["storico_utc"], messaggio["emissione_ns"], messaggio["invio_utc"], scrittura)
                for cambio in movimenti
            ))
    return time.perf_counter_ns() if aggiornato or movimenti else None


# RAW confermato permette di ricostruire OPS anche se il processo si ferma prima della pubblicazione.
def consuma_eventi(args, db):
    motore = Motore()
    misure = []
    messaggi = messaggi_in_sequenza(args.broker)
    stato_raw = raw.leggi_raw(db, args.run_id) if args.raw else None
    precarica(messaggi, motore, db, args.run_id, stato_raw)
    for messaggio, ricezione in messaggi:
        inizio = time.perf_counter_ns()
        if stato_raw is not None:
            raw.registra(db, args.run_id, [messaggio], *stato_raw)
        movimenti = []
        if "evento" in messaggio:
            movimenti = [c for c in applica(motore, messaggio) if c.movimento]
        try:
            pubblicazione = pubblica(db, args, messaggio, movimenti)
        except pyodbc.Error as errore:
            # SQL Server ha annullato la transazione per deadlock. Il RAW è già confermato.
            if errore.args[0] != "40001":
                raise
            pubblicazione = pubblica(db, args, messaggio, movimenti)
        if "evento" in messaggio:
            misure.append(misura(args.run_id, EVENT_DRIVEN, messaggio, ricezione, pubblicazione, inizio))
            if args.raw:
                esito = "RAW + OPS" if pubblicazione is not None else "RAW"
                print(f"[{esito}] {messaggio['evento']} | {len(messaggio['relazioni'])} relazioni evento-oggetto")
        # Un collo condiviso genera più movimenti, ma un solo avviso a video.
        if movimenti:
            ordini = ", ".join(sorted(c.ordine for c in movimenti))
            print(f"[Event-driven] {utc(messaggio['storico_utc']):%H:%M:%S} UTC | "
                  f"{movimenti[0].movimento} sul collo {messaggio['oggetto']} | {ordini}")
        # Il marcatore finale non ha movimenti. Restituire le misure anche a lotto vuoto.
        if messaggio.get("chiusura_ns") == DURATA_NS:
            return misure


# Un ordine invariato conserva lo stato precedente. Le righe di una finestra descrivono gli aggiornamenti.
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
        coinvolti = set()
        for messaggio in messaggi:
            for cambio in applica(motore, messaggio):
                stati[cambio.ordine] = cambio.stato.valori_sql()
                if chiusura and cambio.movimento:
                    coinvolti.add(cambio.ordine)
        posizione = confine["posizione"]
        with db:
            db.execute("INSERT INTO replay.finestre_micro_batch VALUES (?, ?, ?, ?, ?, ?)", (
                args.run_id, chiusura, posizione, len(messaggi), len(stati), ora_utc(),
            ))
            if stati:
                db.cursor().executemany("INSERT INTO replay.stato_micro_batch VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", (
                    (args.run_id, chiusura, ordine, *stato) for ordine, stato in stati.items()
                ))
            if chiusura and messaggi:
                db.cursor().executemany("INSERT INTO replay.eventi_micro_batch VALUES (?, ?, ?, ?, ?, ?, ?)", (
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
            print(f"[Micro-batch] {ora_log(chiusura):%Y-%m-%d %H:%M:%S} UTC | "
                  f"{len(messaggi)} eventi nel lotto, {len(stati)} ordini aggiornati")
        for ordine in sorted(coinvolti):
            previsti, consegnati, *_ = stati[ordine]
            print(f"[Micro-batch] {ordine}: {consegnati}/{previsti} articoli consegnati")
        if chiusura == DURATA_NS:
            return misure


# Ricalcolare a ogni taglio evita che un errore temporaneo passi inosservato dopo la consegna finale.
def verifica(archivio, run_id, piano, aggiornamenti=0, *, con_ops=False):
    tempi = [tempo for tempo, _ in piano]
    dal = bisect_left(tempi, 0)
    attesi = [
        (e.id, e.tipo, e.storico.isoformat(), t, chiusura_evento(t))
        for t, e in piano[dal:]
    ]
    acquisiti = archivio.execute("""
        SELECT evento, tipo, CONVERT(varchar(19), storico_utc, 126) + DATENAME(TZOFFSET, storico_utc),
               emissione_ns, chiusura_ns
        FROM replay.eventi_micro_batch WHERE run_id = ? ORDER BY posizione
    """, (run_id,)).fetchall()
    posizione_finale = len(piano) + aggiornamenti + 1 + numero_finestre()
    cursori = dict(archivio.execute("SELECT percorso, posizione FROM replay.avanzamento WHERE run_id = ?", (run_id,)))
    if [tuple(r) for r in acquisiti] != attesi or cursori != {EVENT_DRIVEN: posizione_finale, MICRO_BATCH: posizione_finale}:
        raise ValueError("Il registro periodico o le posizioni dei consumer divergono dalla sorgente.")

    with closing(sqlite3.connect(":memory:")) as sql:
        sql.executescript(CONTROLLO_SQLITE.read_text(encoding="utf-8"))
        sql.executemany("INSERT INTO archivio VALUES (?, ?, ?, ?, ?, ?)", (
            (i, e.id, e.tipo, e.storico.isoformat(), e.oggetto, json.dumps(e.articoli))
            for i, (_, e) in enumerate(piano, 1)
        ))
        stati = {}
        for chiusura in (0, *chiusure()):
            sql.execute("UPDATE taglio SET posizione = ?", (bisect_left(tempi, chiusura),))
            stati.update({r[0]: r[1:] for r in archivio.execute("""
                SELECT ordine, previsti, consegnati, colli,
                       CONVERT(varchar(19), prima, 126) + DATENAME(TZOFFSET, prima),
                       CONVERT(varchar(19), completa, 126) + DATENAME(TZOFFSET, completa),
                       tentativi, eccezioni
                FROM replay.stato_micro_batch WHERE run_id = ? AND chiusura_ns = ?
            """, (run_id, chiusura))})
            if stati != normalizza_stati(sql.execute("SELECT * FROM stati_attesi")):
                raise ValueError(f"Gli stati al taglio {ora_log(chiusura)} divergono dal ricalcolo SQL.")
        in_finestra = {e.id for _, e in piano[dal:]}
        attesi_movimenti = {r for r in sql.execute("SELECT * FROM movimenti_attesi") if r[0] in in_finestra}
    registro = {tuple(r) for r in archivio.execute("""
        SELECT evento, ordine, collo, movimento FROM replay.registro_eccezioni WHERE run_id = ?
    """, (run_id,))}
    if registro != attesi_movimenti:
        raise ValueError("I movimenti delle eccezioni divergono dal ricalcolo SQL.")
    misure = {r[0]: r[1:] for r in archivio.execute("""
        SELECT percorso, COUNT(evento), COUNT(*) - COUNT(evento), COUNT(pubblicazione_ns)
        FROM replay.misure_latenza WHERE run_id = ? GROUP BY percorso
    """, (run_id,))}
    pubblicati = {r[0] for r in registro}
    if con_ops:
        pubblicati.update(ops.eventi_pubblicati(archivio, run_id) & in_finestra)
    misurati = {r[0] for r in archivio.execute("""
        SELECT evento FROM replay.misure_latenza
        WHERE run_id = ? AND percorso = ? AND pubblicazione_ns IS NOT NULL
    """, (run_id, EVENT_DRIVEN))}
    if misurati != pubblicati:
        raise ValueError("Le latenze registrate divergono dagli eventi pubblicati.")
    eventi_avvisati = len(pubblicati)
    finestre = numero_finestre()
    if (misure.get(EVENT_DRIVEN, (0, 0, 0)) != (len(attesi), 0, eventi_avvisati)
            or misure.get(MICRO_BATCH) != (len(attesi), finestre, len(attesi) + finestre)):
        raise ValueError("Le misure sono incomplete per gli eventi, i lotti o le pubblicazioni.")
    print(f"[Verifica SQL] {len(stati)} stati finali e {len(registro)} movimenti nel tratto. "
          f"Riconciliati {len(acquisiti)} eventi dei lotti.")


def apri_archivio():
    return pyodbc.connect(LOGISTICS_DWH, timeout=8, autocommit=False)


def prossimo_run(db):
    # Il blocco resta fino al commit della nuova esecuzione. Il RAW preesistente
    # ha identificativi assegnati dal precedente archivio locale.
    ultimo = db.execute("""
        SELECT COALESCE(MAX(run_id), 0) FROM replay.esecuzioni_distribuite WITH (UPDLOCK, HOLDLOCK)
    """).fetchone()[0]
    if db.execute("SELECT OBJECT_ID(N'raw.eventi', N'U')").fetchone()[0] is not None:
        storico = db.execute("""
            SELECT MAX(run_id) FROM (
                SELECT MAX(run_id) AS run_id FROM raw.eventi
                UNION ALL SELECT MAX(run_id) FROM raw.oggetti
                UNION ALL SELECT MAX(run_id) FROM raw.eventi_oggetti
                UNION ALL SELECT MAX(run_id) FROM raw.attributi_oggetti
                UNION ALL SELECT MAX(run_id) FROM raw.relazioni_oggetti
            ) AS acquisizioni
        """).fetchone()[0]
        ultimo = max(ultimo, storico or 0)
    return ultimo + 1


def termina(processo):
    if processo.poll() is None:
        processo.terminate()
        processo.wait()


# Ogni processo ha il proprio ciclo di vita. Un consumer fermo può lasciare gli altri in attesa del broker.
def esegui_processi(args, run_id, servizio_ms, attesa_coda_s, *, ritardo, raffica):
    percorso = Path(__file__).resolve()
    # Su Windows avvia il binario Python direttamente per gestire il PID del servizio.
    python = getattr(sys, "_base_executable", sys.executable)
    with ExitStack() as risorse:
        cartella_misure = Path(risorse.enter_context(TemporaryDirectory(prefix="ocel-misure-")))
        comando_broker = [
            python, "-u", str(percorso.parent / "ocel" / "broker.py"), "--seme", str(args.seme),
            "--servizio-ms", *map(str, servizio_ms), "--divisore", str(args.divisore),
            "--trasporto", args.trasporto, "--distribuzione", args.distribuzione,
        ]
        if ritardo:
            comando_broker.extend(("--trattieni", ritardo.evento, str(ritardo.confine_ns), str(ritardo.attesa_ms)))
        broker = subprocess.Popen(comando_broker, stdout=subprocess.PIPE, text=True)
        risorse.callback(termina, broker)
        risorse.callback(broker.stdout.close)
        indirizzo = broker.stdout.readline().strip()
        if not indirizzo.startswith("http://127.0.0.1:"):
            raise RuntimeError("Il broker non ha comunicato il proprio indirizzo.")
        comando = [sys.executable, "-u", str(percorso), "--broker", indirizzo,
                   "--inizio", args.inizio.isoformat(), "--fine", args.fine.isoformat(),
                   "--finestra-minuti", str(args.finestra_minuti)]
        file_misure = {ruolo: cartella_misure / f"{ruolo}.json" for ruolo in (EVENT_DRIVEN, MICRO_BATCH)}
        processi = {}
        for ruolo, file in file_misure.items():
            opzioni = ["--run-id", str(run_id), "--ruolo", ruolo, "--file-misure", str(file)]
            if args.raw and ruolo == EVENT_DRIVEN:
                opzioni.append("--raw")
            processo = subprocess.Popen([*comando, *opzioni])
            risorse.callback(termina, processo)
            processi[ruolo] = processo
        comando_produttore = [*comando, "--ruolo", "produttore", "--velocita", str(args.velocita)]
        file_misure["produttore"] = cartella_misure / "produttore.json"
        comando_produttore.extend(["--file-misure", str(file_misure["produttore"])])
        if args.raw:
            comando_produttore.append("--raw")
        if raffica:
            comando_produttore.extend(("--invia-raffica", "--eventi-raffica", str(args.eventi_raffica),
                                       "--ogni-finestre", str(args.ogni_finestre)))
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
        consumi = {"broker": richiesta(indirizzo, "/risorse")}
        misure = []
        for ruolo, file in file_misure.items():
            dati = json.loads(file.read_text(encoding="utf-8"))
            misure.extend(dati["misure"])
            consumi[ruolo] = dati["risorse"]
        return misure, consumi


def coppia_riordino(piano):
    # Per dimostrare il sorpasso servono entrambi gli eventi nello stesso lotto.
    tentativi = {}
    for tempo, evento in piano:
        if tempo < 0:
            continue
        confine = chiusura_evento(tempo)
        chiave = (confine, evento.oggetto)
        if evento.tipo == FALLIMENTO:
            tentativi.setdefault(chiave, evento.id)
        elif evento.tipo == CONSEGNA and chiave in tentativi:
            return RitardoTrasporto(tentativi[chiave], confine, 2000), evento.id
    raise ValueError("Per --fuori-ordine servono fallimento e consegna dello stesso collo nella stessa finestra.")


def verifica_riordino(db, run_id, ritardo, id_consegna):
    eventi = {r[0]: r[1:] for r in db.execute("""
        SELECT evento, posizione, posizione_arrivo, disponibile_broker_ns, ricezione_ns,
               inizio_elaborazione_ns, pubblicazione_ns
        FROM replay.misure_latenza WHERE run_id = ? AND percorso = ? AND evento IN (?, ?)
    """, (run_id, EVENT_DRIVEN, ritardo.evento, id_consegna))}
    lotto = db.execute("""
        SELECT posizione, posizione_arrivo, pianificato_ns, ricezione_ns, pubblicazione_ns
        FROM replay.misure_latenza WHERE run_id = ? AND percorso = ? AND chiusura_ns = ? AND evento IS NULL
    """, (run_id, MICRO_BATCH, ritardo.confine_ns)).fetchone()
    if len(eventi) != 2 or not lotto:
        raise ValueError("Mancano le misure del tentativo, della consegna o del lotto.")
    fallimento, arrivo_fallimento, disponibile_fallimento, ricevuto_fallimento, _, scritto_fallimento = (
        eventi[ritardo.evento]
    )
    consegna, arrivo_consegna, _, ricevuta_consegna, avvio_consegna, scritta_consegna = eventi[id_consegna]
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


# Confrontare con gli invii distribuiti distingue il raggruppamento alla fonte dal normale servizio FIFO.
def verifica_raffica(db, run_id, riferimento_run_id, args):
    confini = finestre_raffica(chiusure(), args.ogni_finestre)
    # Verifica gli ultimi N eventi di ogni finestra con una sola lettura.
    righe = db.execute("""
        WITH invii AS (
            SELECT chiusura_ns, invio_ns, ingresso_broker_ns,
                   ROW_NUMBER() OVER (PARTITION BY chiusura_ns ORDER BY posizione DESC) AS indice
            FROM replay.misure_latenza
            WHERE run_id=? AND percorso=? AND evento IS NOT NULL
        )
        SELECT chiusura_ns, COUNT(*), COUNT(DISTINCT invio_ns), COUNT(DISTINCT ingresso_broker_ns)
        FROM invii WHERE indice<=? GROUP BY chiusura_ns
    """, (run_id, EVENT_DRIVEN, args.eventi_raffica))
    gruppi = {r[0]: tuple(r[1:]) for r in righe}
    for fine in confini:
        if gruppi.get(fine) != (args.eventi_raffica, 1, 1):
            raise ValueError(f"Invio della raffica non confermato alla chiusura {fine}.")
    riferimento, raffica = [
        db.execute("""
            SELECT evento, servizio_broker_ns, ritardo_trasporto_ns FROM replay.misure_latenza
            WHERE run_id = ? AND percorso = ? AND evento IS NOT NULL ORDER BY posizione
        """, (prova, EVENT_DRIVEN)).fetchall()
        for prova in (riferimento_run_id, run_id)
    ]
    if riferimento != raffica:
        raise ValueError("Gli eventi o i tempi di servizio e trasporto differiscono tra le due prove FIFO.")
    print(f"[Raffica] Verificate {len(confini)} raffiche da {args.eventi_raffica} eventi ciascuna.")


def versione_codice():
    # L'impronta distingue anche modifiche locali non ancora registrate in Git.
    try:
        commit = subprocess.check_output(
            ["git", "rev-parse", "HEAD"], cwd=RADICE, stderr=subprocess.DEVNULL, text=True
        ).strip()
    except (OSError, subprocess.CalledProcessError):
        commit = None
    h = hashlib.sha256()
    for pattern in ("*.py", "ocel/*.py", "sql/**/*.sql", "hop/*.hwf", "hop/metadata/rdbms/*.json", "requirements.txt"):
        for file in sorted(RADICE.glob(pattern)):
            h.update(file.relative_to(RADICE).as_posix().encode() + b"\0")
            h.update(hashlib.sha256(file.read_bytes()).digest())
    return commit, h.hexdigest()


def esegui(db, args, piano, servizio_ms, *, riferimento_run_id=None, ritardo=None, raffica=False):
    with db:
        run_id = prossimo_run(db)
        db.execute("""
            INSERT INTO replay.esecuzioni_distribuite (
                run_id, stato, avvio_utc, inizio_log_utc, fine_log_utc, fattore_replay, velocita
            ) VALUES (?, 'in_corso', ?, ?, ?, ?, ?)
        """, (run_id, ora_utc(), INIZIO.isoformat(), ora_log(DURATA_NS).isoformat(),
              FATTORE_REPLAY, args.velocita))
        commit, impronta = versione_codice()
        db.execute("""
            INSERT INTO replay.configurazioni
                (run_id, finestra_minuti, usa_raw, replica, commit_git, impronta_sha256,
                 protocollo, porta, autenticazione, cifrata)
            SELECT ?, ?, ?, ?, ?, ?, net_transport, local_tcp_port, auth_scheme,
                   CASE WHEN encrypt_option='TRUE' THEN 1 ELSE 0 END
            FROM sys.dm_exec_connections WHERE session_id=@@SPID
        """, run_id, args.finestra_minuti, args.raw, args.replica, commit, impronta)
        if getattr(args, "campagna", None):
            db.execute("UPDATE replay.configurazioni SET campagna=?, scenario=? WHERE run_id=?",
                       args.campagna, args.scenario, run_id)
        db.cursor().executemany("INSERT INTO replay.avanzamento VALUES (?, ?, 0)",
                                [(run_id, EVENT_DRIVEN), (run_id, MICRO_BATCH)])
        db.execute("""INSERT INTO replay.profili_broker
                       (run_id, riferimento_run_id, servizio_min_ms, servizio_max_ms, seme, modalita_temporale)
                       VALUES (?, ?, ?, ?, ?, ?)""",
                   (run_id, riferimento_run_id, *servizio_ms, args.seme, args.modalita_temporale))
        if args.trasporto != "baseline":
            mediana, p95 = PROFILI[args.trasporto]
            if args.distribuzione == "uniforme":
                p95 = mediana * 19 // 10
            db.execute("INSERT INTO replay.profili_trasporto VALUES (?, ?, ?, ?, ?)",
                       (run_id, args.trasporto, args.distribuzione, mediana, p95))
        if ritardo:
            db.execute("INSERT INTO replay.profili_riordino VALUES (?, ?, ?, ?)",
                       (run_id, ritardo.evento, ritardo.confine_ns, ritardo.attesa_ms))
        if raffica:
            db.execute("""INSERT INTO replay.profili_raffica
                          (run_id, chiusura_ns, numero_eventi, ogni_finestre) VALUES (?, ?, ?, ?)""",
                       (run_id, chiusura_evento(0), args.eventi_raffica, args.ogni_finestre))
    stato = "errore"
    try:
        print(f"Esecuzione {run_id} | LOGISTICS_DWH.replay")
        print(f"Replay {args.accelerazione:g}x | {args.modalita_temporale} | {INIZIO:%Y-%m-%d %H:%M:%S} - "
              f"{args.fine:%Y-%m-%d %H:%M:%S} UTC | {numero_finestre()} finestre "
              f"da {args.finestra_minuti} min | durata nominale "
              f"{DURATA_NS / NS / args.velocita:g} s", flush=True)
        if args.divisore != 1:
            print(f"[Tempo] Ritardi artificiali divisi per {args.divisore:g}. Tempi misurati sul PC inalterati.")
        if servizio_ms[1]:
            print(f"[Broker] Coda FIFO con servizio {servizio_ms[0]/args.divisore:g}-{servizio_ms[1]/args.divisore:g} ms per evento "
                  f"e seme {args.seme}.", flush=True)
        attesa_coda_s = sum(t >= 0 for t, _ in piano) * servizio_ms[1] * MS / NS
        if args.trasporto != "baseline":
            # La lognormale non ha limite superiore. Riprodurre il massimo
            # estratto dal broker evita di troncare la coda della distribuzione.
            campioni = ritardi_ns(args.trasporto, args.distribuzione, args.seme)
            attesa_coda_s += max(next(campioni) for t, _ in piano if t >= 0) / NS
            print(f"[Trasporto] {args.trasporto}, {args.distribuzione}, seme {args.seme}.")
        if ritardo:
            attesa_coda_s += ritardo.attesa_ms * MS / NS
            print(f"[Broker] Trattiene {ritardo.evento} fino a {ritardo.attesa_ms/args.divisore:g} ms dopo il marcatore "
                  f"delle {ora_log(ritardo.confine_ns):%H:%M} UTC.", flush=True)
        misure, consumi = esegui_processi(args, run_id, servizio_ms, attesa_coda_s / args.divisore,
                                 ritardo=ritardo, raffica=raffica)
        # Le scritture di misura arrivano dopo il completamento di entrambi i consumer.
        with db:
            db.cursor().executemany("""
                INSERT INTO replay.risorse_processi (run_id, ruolo, cpu_ms, picco_ram_byte)
                VALUES (?, ?, ?, ?)
            """, [(run_id, ruolo, cpu, ram) for ruolo, (cpu, ram) in consumi.items()])
            db.cursor().executemany("""
                INSERT INTO replay.misure_latenza (
                    run_id, percorso, posizione, evento, chiusura_ns, pianificato_ns, invio_ns,
                    ingresso_broker_ns, servizio_broker_ns, disponibile_broker_ns, ricezione_ns, pubblicazione_ns,
                    posizione_arrivo, ritardo_trasporto_ns, inizio_elaborazione_ns
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, misure)
        verifica(db, run_id, piano, sum(t >= INIZIO for t, _ in args.contesto.autonomi), con_ops=args.raw)
        if args.raw:
            raw.verifica_raw(run_id, piano, args.contesto)
            ops.verifica(db, run_id, piano)
        if args.trasporto != "baseline":
            # Un evento è tardivo se arriva dopo almeno un evento successivo.
            # Escludere marcatori e seconda copia micro-batch dal denominatore.
            totale, tardivi = db.execute("""
                SELECT COUNT(*), SUM(CASE WHEN posizione < massimo THEN 1 ELSE 0 END)
                FROM (
                    SELECT posizione, MAX(posizione) OVER (ORDER BY posizione_arrivo
                        ROWS UNBOUNDED PRECEDING) AS massimo
                    FROM replay.misure_latenza
                    WHERE run_id=? AND percorso=? AND evento IS NOT NULL
                ) arrivi
            """, (run_id, EVENT_DRIVEN)).fetchone()
            print(f"[Trasporto] Fuori ordine: {tardivi}/{totale} ({100*tardivi/totale:.1f}%).")
        if ritardo:
            verifica_riordino(db, run_id, ritardo, args.consegna_ritardata)
        if raffica:
            verifica_raffica(db, run_id, riferimento_run_id, args)
        for ruolo, (cpu, ram) in consumi.items():
            picco = f"{ram / 1024**2:.1f} MiB" if ram is not None else "n.d."
            print(f"[{ruolo}] CPU {cpu:.0f} ms | picco RAM {picco}")
        stato = "completata"
    except KeyboardInterrupt:
        stato = "interrotta"
        raise
    finally:
        with db:
            db.execute("""
                UPDATE replay.esecuzioni_distribuite SET stato = ?, termine_utc = ? WHERE run_id = ?
            """, (stato, ora_utc(), run_id))
    return run_id


def stampa_confronto(db, prove):
    for run_id, scenario in prove:
        eventi, accodati, attesa_massima = db.execute("""
            SELECT COUNT(*), COALESCE(SUM(CASE WHEN coda_broker_ms > 0 THEN 1 ELSE 0 END), 0), COALESCE(MAX(coda_broker_ms), 0)
            FROM replay.latenze_replay WHERE run_id = ? AND percorso = ? AND evento IS NOT NULL
        """, (run_id, EVENT_DRIVEN)).fetchone()
        print(f"[Latenze reali] Run {run_id}, {scenario}, {accodati} eventi su {eventi} in attesa in coda. "
              f"Attesa massima {attesa_massima:.0f} ms.")
        for _, collo, movimento, coda, servizio, avviso, anticipo in db.execute("""
            SELECT DISTINCT r.posizione, r.collo, r.movimento, e.coda_broker_ms, e.servizio_broker_ms, e.invio_a_pubblicazione_ms,
                   m.invio_a_pubblicazione_ms - e.invio_a_pubblicazione_ms
            FROM replay.registro_eccezioni r
            JOIN replay.latenze_replay e ON e.run_id = r.run_id AND e.posizione = r.posizione AND e.percorso = ?
            JOIN replay.latenze_replay m ON m.run_id = r.run_id AND m.posizione = r.posizione AND m.percorso = ?
            WHERE r.run_id = ? ORDER BY r.posizione
        """, (EVENT_DRIVEN, MICRO_BATCH, run_id)):
            print(f"  {collo} | {movimento}: coda {coda:.0f} ms, servizio {servizio:.0f} ms, "
                  f"avviso dopo {avviso:.0f} ms, anticipo sul lotto {anticipo:.0f} ms")
        for chiusura, ritardo in db.execute("""
            SELECT chiusura_ns, pianificato_a_pubblicazione_ms FROM replay.latenze_replay
            WHERE run_id = ? AND percorso = ? AND evento IS NULL ORDER BY chiusura_ns
        """, (run_id, MICRO_BATCH)):
            print(f"  lotto delle {ora_log(chiusura):%Y-%m-%d %H:%M:%S} UTC pubblicato {ritardo:.0f} ms dopo il confine previsto")


def valida_raffiche(args, piano):
    # Validare entrambe le prove prima di riservare un run_id.
    conteggi = {}
    for t, _ in piano:
        if t >= 0:
            fine = chiusura_evento(t)
            conteggi[fine] = conteggi.get(fine, 0) + 1
    for fine in finestre_raffica(chiusure(), args.ogni_finestre):
        n = conteggi.get(fine, 0)
        if n < args.eventi_raffica:
            raise ValueError(f"Finestra fino a {ora_log(fine)}: {n} eventi, richiesti {args.eventi_raffica}.")


def avvia(args, *, riferimento_raffica=None):
    print(f"Sorgente: SQL Server {SERVER}/OCEL_SOURCE", flush=True)
    piano, args.contesto = prepara_replay(args.raw)
    servizio = args.servizio_ms or SERVIZIO_CODA_MS
    if not any(t >= 0 for t, _ in piano):
        raise ValueError("Nessun evento nel periodo selezionato.")
    if args.confronta_raffica:
        valida_raffiche(args, piano)
    ritardo = None
    if args.fuori_ordine:
        ritardo, args.consegna_ritardata = coppia_riordino(piano)
    with closing(apri_archivio()) as db:
        with db:
            db.execute((SQL / "replay/crea_replay.sql").read_text(encoding="utf-8"))
            if args.raw:
                db.execute(raw.SCHEMA.read_text(encoding="utf-8"))
                ops.prepara(db)
        if args.confronta_raffica:
            # Nella campagna D è già la prova distribuita per E e F.
            riferimento = riferimento_raffica or esegui(db, args, piano, servizio)
            carico = esegui(db, args, piano, servizio, riferimento_run_id=riferimento, raffica=True)
            stampa_confronto(db, ((riferimento, "FIFO a invii distribuiti"), (carico, "FIFO con raffica")))
            return carico
        elif args.confronta_latenza:
            base = esegui(db, args, piano, SERVIZIO_BASE_MS)
            carico = esegui(db, args, piano, servizio, riferimento_run_id=base)
            stampa_confronto(db, ((base, "base"), (carico, "coda FIFO")))
        else:
            return esegui(db, args, piano, args.servizio_ms or SERVIZIO_BASE_MS, ritardo=ritardo)


def numero_positivo(valore):
    numero = float(valore)
    if numero <= 0 or not math.isfinite(numero):
        raise argparse.ArgumentTypeError("specificare un numero finito maggiore di zero")
    return numero


def parametri():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--inizio", type=data_utc, default=INIZIO_DEMO, help="Inizio incluso, ISO 8601 con fuso.")
    parser.add_argument("--fine", type=data_utc, default=FINE_DEMO, help="Fine esclusa, ISO 8601 con fuso.")
    parser.add_argument("--finestra-minuti", type=int, default=60, help="Minuti storici per lotto (default 60).")
    parser.add_argument("--servizio-ms", nargs=2, type=int, metavar=("MIN", "MAX"),
                        help="Tempo di servizio FIFO per evento in ms prima della scala temporale.")
    parser.add_argument("--modalita-temporale", choices=("stress", "proporzionale"), default="stress",
                        help="Stress mantiene i ritardi artificiali. Proporzionale li divide per 60 x velocità.")
    parser.add_argument("--velocita", type=numero_positivo, default=2.0,
                        help="Fattore di accelerazione del replay (default 2).")
    scenari = parser.add_mutually_exclusive_group()
    scenari.add_argument("--confronta-latenza", action="store_true",
                         help="Ripete lo stesso tratto con una coda FIFO a tempi di servizio simulati.")
    scenari.add_argument("--confronta-raffica", action="store_true",
                         help="Confronta invii distribuiti e raffiche a fine finestra.")
    parser.add_argument("--eventi-raffica", type=int, default=EVENTI_RAFFICA,
                        help="Ultimi eventi da inviare insieme in ciascuna finestra scelta (default 10).")
    parser.add_argument("--ogni-finestre", type=int, default=0,
                        help="Ripeti ogni N finestre dalla prima (0: solo prima, 1: tutte).")
    scenari.add_argument("--fuori-ordine", action="store_true",
                         help="Ritarda il tentativo di consegna fallito oltre la chiusura della sua finestra.")
    parser.add_argument("--replica", type=int, default=1, help="Numero della replica sperimentale.")
    parser.add_argument("--trasporto", choices=PROFILI, default="baseline",
                        help="Latenza sintetica indipendente prima della FIFO (default baseline).")
    parser.add_argument("--distribuzione", choices=DISTRIBUZIONI, default="lognormale",
                        help="Distribuzione della latenza di trasporto.")
    parser.add_argument("--seme", type=int, default=42, help="Seme del servizio e del trasporto (default 42).")
    parser.add_argument("--raw", action="store_true", help="Acquisizione RAW e aggiornamento OPS nello stesso consumer event-driven.")
    parser.add_argument("--ruolo", choices=("produttore", EVENT_DRIVEN, MICRO_BATCH), help=argparse.SUPPRESS)
    parser.add_argument("--broker", help=argparse.SUPPRESS)
    parser.add_argument("--run-id", type=int, help=argparse.SUPPRESS)
    parser.add_argument("--file-misure", type=Path, help=argparse.SUPPRESS)
    parser.add_argument("--invia-raffica", action="store_true", help=argparse.SUPPRESS)
    return parser


def main():
    parser = parametri()
    args = parser.parse_args()
    try:
        configura(args)
        if args.ruolo is None:
            avvia(args)
            return
        misure = []
        if args.ruolo == "produttore":
            produci(args)
        else:
            consuma = consuma_eventi if args.ruolo == EVENT_DRIVEN else consuma_finestre
            with closing(apri_archivio()) as db:
                misure = consuma(args, db)
        if args.file_misure:
            dati = {"risorse": risorse_processo(), "misure": misure}
            args.file_misure.write_text(json.dumps(dati), encoding="utf-8")
    except KeyboardInterrupt:
        parser.exit(130, "Replay interrotto. Le transazioni confermate sono consultabili.\n")
    except (OSError, pyodbc.Error, sqlite3.Error, ValueError, RuntimeError, OverflowError) as errore:
        parser.exit(1, f"Errore nel replay distribuito: {errore}\n")


if __name__ == "__main__":
    main()
