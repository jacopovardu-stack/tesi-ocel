"""Misura su clock reale quando un lettore vede i risultati della pipeline OCEL."""

import argparse
import hashlib
import json
import sqlite3
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory
from threading import Event

from collaudi.pipeline_ocel import Pipeline, configura, modo_journal, riconcilia, sola_lettura
from replay_ocel import Clock, NS, carica, pianifica


ORDINE = "o-990018"
FALLIMENTO = "fail_p-660026_5"
CONSEGNA = "deliver_p-660026"
FINESTRA_NS = NS
INIZIO_TRATTO_NS = 100_000_000
FINE_TRATTO_NS = 600_000_000
INTERVALLO_LETTURA_S = 0.005
VISIBILITA_SQL = """
SELECT EXISTS(SELECT 1 FROM registro_eccezioni WHERE ordine = ? AND evento = ? AND movimento = 'apertura'),
       EXISTS(SELECT 1 FROM registro_eccezioni WHERE ordine = ? AND evento = ? AND movimento = 'chiusura'),
       EXISTS(SELECT 1 FROM stato_ordine WHERE ordine = ? AND completa <> '')
"""
ESITI = ("apertura", "chiusura", "completamento")


def scrittore(database):
    db = sqlite3.connect(database, isolation_level="IMMEDIATE", timeout=10)
    try:
        if db.execute("PRAGMA journal_mode = WAL").fetchone()[0] != "wal":
            raise RuntimeError("SQLite non ha attivato il journal WAL.")
        db.execute("PRAGMA synchronous = FULL")
    except BaseException:
        db.close()
        raise
    return db


def prepara(database, prefisso):
    with closing(scrittore(database)) as db:
        configura(db, {"prova": "baseline_latenza_reale"})
        pipeline = Pipeline(db, FINESTRA_NS)
        for posizione, (emissione, evento) in enumerate(prefisso, 1):
            pipeline.acquisisci(posizione, evento, emissione, emissione)
            pipeline.applica_disponibili(emissione)
        pipeline.pubblica()
        stato = db.execute("SELECT consegnati, previsti, eccezioni FROM stato_ordine WHERE ordine = ?",
                           (ORDINE,)).fetchone()
        if stato != (4, 5, 0):
            raise ValueError(f"Stato iniziale inatteso per {ORDINE}: {stato}")
    riconcilia(database)


def osserva(database, pronto, termina):
    parametri = (ORDINE, FALLIMENTO, ORDINE, CONSEGNA, ORDINE)
    visibili = {}
    intervalli = []
    ultima_lettura = None
    with closing(sola_lettura(database)) as lettore:
        if any(lettore.execute(VISIBILITA_SQL, parametri).fetchone()):
            raise ValueError("La replica contiene già uno dei risultati sotto misura.")
        pronto.set()
        while not termina.is_set():
            riga = lettore.execute(VISIBILITA_SQL, parametri).fetchone()
            adesso = time.perf_counter_ns()
            if ultima_lettura is not None:
                intervalli.append(adesso - ultima_lettura)
            ultima_lettura = adesso
            for nome, visibile in zip(ESITI, riga):
                if visibile:
                    visibili.setdefault(nome, adesso)
            if len(visibili) == len(ESITI):
                return visibili, intervalli
            termina.wait(INTERVALLO_LETTURA_S)
    raise TimeoutError("Il lettore non ha osservato tutti e tre gli esiti.")


def esegui_prova(database, tratto, origine_ns):
    prima_della_scrittura = {}
    pronto, termina = Event(), Event()
    with closing(scrittore(database)) as db, ThreadPoolExecutor(max_workers=1) as esecutore:
        pipeline = Pipeline(db, FINESTRA_NS)
        lettura = esecutore.submit(osserva, database, pronto, termina)
        try:
            if not pronto.wait(timeout=5):
                if lettura.done():
                    lettura.result()
                raise TimeoutError("La connessione del lettore non è pronta.")
            clock = Clock(reale=True)
            for offset, posizione, evento in tratto:
                clock.raggiungi(offset)
                ingresso = time.perf_counter_ns()
                if evento.id in (FALLIMENTO, CONSEGNA):
                    prima_della_scrittura[evento.id] = ingresso
                pipeline.acquisisci(posizione, evento, origine_ns + offset, origine_ns + ingresso - clock.inizio)
                pipeline.applica_disponibili(origine_ns + clock.adesso(offset))
            if pipeline.chiusura != origine_ns + FINESTRA_NS:
                raise RuntimeError("La consegna ha superato la finestra prevista durante la prova.")
            offset_chiusura = pipeline.chiusura - origine_ns
            clock.raggiungi(offset_chiusura)
            pipeline.pubblica()
            visibili, intervalli = lettura.result(timeout=5)
        finally:
            termina.set()

    verifica = riconcilia(database)
    if verifica["elaborati"] != tratto[-1][1] or verifica["ordini_in_attesa_di_pubblicazione"]:
        raise ValueError("Il tratto misurato non è stato pubblicato integralmente.")
    fallimento = prima_della_scrittura[FALLIMENTO]
    consegna = prima_della_scrittura[CONSEGNA]
    ms = 1_000_000
    return {
        "apertura_da_ingresso_ms": (visibili["apertura"] - fallimento) / ms,
        "chiusura_da_ingresso_ms": (visibili["chiusura"] - consegna) / ms,
        "completamento_da_ingresso_ms": (visibili["completamento"] - consegna) / ms,
        "anticipo_apertura_sulla_consegna_ms": (consegna - visibili["apertura"]) / ms,
        "completamento_dal_confine_finestra_ms": (visibili["completamento"] - clock.inizio - offset_chiusura) / ms,
        "intervallo_massimo_tra_letture_ms": max(intervalli) / ms,
    }


def misura(database, ripetizioni):
    if modo_journal() != "wal":
        raise RuntimeError("Per questa prova serve un Python con SQLite 3.51.3 o un backport del fix WAL.")
    eventi, _ = carica(database)
    piano = pianifica(eventi, 60)
    inizio = next(i for i, (_, evento) in enumerate(piano) if evento.id == FALLIMENTO)
    fine = next(i for i, (_, evento) in enumerate(piano) if evento.id == CONSEGNA)
    prefisso = piano[:inizio]
    durata = piano[fine][0] - piano[inizio][0]
    origine_ns = (prefisso[-1][0] // FINESTRA_NS + 1) * FINESTRA_NS
    tratto = [
        (INIZIO_TRATTO_NS + round((emissione - piano[inizio][0]) * (FINE_TRATTO_NS - INIZIO_TRATTO_NS) / durata),
         posizione, evento)
        for posizione, (emissione, evento) in enumerate(piano[inizio:fine + 1], inizio + 1)
    ]
    valori = []
    with TemporaryDirectory(prefix="latenza-reale-ocel-") as temp:
        base = Path(temp) / "prefisso.sqlite"
        prepara(base, prefisso)
        for indice in range(1, ripetizioni + 1):
            operativo = Path(temp) / f"prova-{indice}.sqlite"
            with closing(sola_lettura(base)) as sorgente, closing(sqlite3.connect(operativo)) as destinazione:
                sorgente.backup(destinazione)
            valori.append(esegui_prova(operativo, tratto, origine_ns))
            print(f"Prova {indice}/{ripetizioni} verificata.", flush=True)

    statistiche = {}
    for metrica in valori[0]:
        campioni = [prova[metrica] for prova in valori]
        statistiche[metrica] = {"minimo": min(campioni), "mediana": median(campioni), "massimo": max(campioni)}
    with database.open("rb") as file:
        impronta = hashlib.file_digest(file, "sha256").hexdigest()
    return {
        "ordine": ORDINE, "evento_fallimento": FALLIMENTO, "evento_consegna": CONSEGNA,
        "sorgente_sha256": impronta, "versione_sqlite": sqlite3.sqlite_version,
        "journal": "wal", "synchronous": "FULL", "clock": "reale sul tratto misurato",
        "eventi_prefisso_precaricati": len(prefisso), "eventi_tratto_misurato": len(tratto),
        "finestra_ms": FINESTRA_NS / 1_000_000, "intervallo_lettura_richiesto_ms": INTERVALLO_LETTURA_S * 1_000,
        "fallimento_previsto_ms": INIZIO_TRATTO_NS / 1_000_000, "consegna_prevista_ms": FINE_TRATTO_NS / 1_000_000,
        "statistiche_ms": statistiche, "prove": valori,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", type=Path, default=Path("data/order-management.sqlite"))
    parser.add_argument("--ripetizioni", type=int, default=10)
    parser.add_argument("--output", type=Path, required=True, help="Nuovo JSON per le misure.")
    args = parser.parse_args()
    if args.ripetizioni < 1:
        parser.error("serve almeno una ripetizione")
    if args.output.exists() or not args.output.parent.is_dir():
        parser.error("specificare un nuovo file di output in una directory esistente")
    try:
        risultato = misura(args.database, args.ripetizioni)
        with args.output.open("x", encoding="utf-8") as file:
            json.dump(risultato, file, ensure_ascii=False, indent=2)
            file.write("\n")
    except (OSError, sqlite3.Error, ValueError, RuntimeError) as errore:
        parser.exit(1, f"{errore}\n")
    print(f"Misure salvate in {args.output.resolve()}")


if __name__ == "__main__":
    main()
