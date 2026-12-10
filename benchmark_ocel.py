"""Confronta la persistenza SQLite del replay OCEL a tempo virtuale."""

import argparse
import json
import sqlite3
import time
from collections import defaultdict
from contextlib import closing
from dataclasses import dataclass
from itertools import groupby
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory

from replay_ocel import (
    CONSEGNA, NS, avvia_event_driven, carica, iso, numero_positivo, pianifica,
)


# Le relazioni statiche OCEL collegano colli e ordini. La sequenza SQL apre
# un'eccezione al primo fallimento della serie e la chiude alla consegna.
REGISTRO_SQL = """
WITH esiti AS (
    SELECT ocel_id AS evento, ocel_time AS storico, 'apertura' AS movimento
    FROM event_faileddelivery
    UNION ALL
    SELECT ocel_id, ocel_time, 'chiusura' FROM event_packagedelivered
), sequenza AS (
    SELECT e.*, r.ocel_object_id AS collo,
           LAG(e.movimento) OVER (
               PARTITION BY r.ocel_object_id
               ORDER BY julianday(e.storico), e.movimento, e.evento
           ) AS precedente
    FROM esiti e JOIN event_object r ON r.ocel_event_id = e.evento
    WHERE r.ocel_qualifier = 'shipped package'
), colli_ordini AS (
    SELECT DISTINCT c.ocel_source_id AS collo, a.ocel_source_id AS ordine
    FROM object_object c JOIN object_object a ON a.ocel_target_id = c.ocel_target_id
    WHERE c.ocel_qualifier = 'contains' AND a.ocel_qualifier = 'comprises'
)
SELECT s.evento, c.ordine, s.collo, s.movimento
FROM sequenza s JOIN colli_ordini c ON c.collo = s.collo
WHERE (s.movimento = 'apertura' AND s.precedente IS NOT 'apertura')
   OR (s.movimento = 'chiusura' AND s.precedente = 'apertura')
"""

SCHEMA = """
CREATE TABLE stato_ordine (
    ordine TEXT PRIMARY KEY,
    previsti INTEGER NOT NULL,
    consegnati INTEGER NOT NULL,
    colli INTEGER NOT NULL,
    prima TEXT NOT NULL,
    completa TEXT NOT NULL,
    tentativi INTEGER NOT NULL,
    eccezioni INTEGER NOT NULL,
    visibilita_ns INTEGER NOT NULL
);
CREATE TABLE registro_eccezioni (
    evento TEXT NOT NULL,
    ordine TEXT NOT NULL,
    collo TEXT NOT NULL,
    movimento TEXT NOT NULL CHECK (movimento IN ('apertura', 'chiusura')),
    emissione_ns INTEGER NOT NULL,
    visibilita_ns INTEGER NOT NULL,
    PRIMARY KEY (evento, ordine, collo, movimento)
);
"""

SCRIVI_STATO_SQL = """
INSERT INTO stato_ordine VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT (ordine) DO UPDATE SET
    previsti = excluded.previsti, consegnati = excluded.consegnati,
    colli = excluded.colli, prima = excluded.prima, completa = excluded.completa,
    tentativi = excluded.tentativi, eccezioni = excluded.eccezioni,
    visibilita_ns = excluded.visibilita_ns
"""


@dataclass(frozen=True)
class Lotto:
    istante_ns: int
    stati: tuple
    registro: tuple


def valori_stato(valori):
    previsti, consegnati, colli, prima, completa, tentativi, eccezioni = valori
    return previsti, consegnati, colli, iso(prima), iso(completa), tentativi, eccezioni


def movimenti_eccezioni(cambi, eccezioni_attive):
    for cambio in cambi:
        evento = cambio.evento
        chiave = (cambio.ordine, evento.oggetto)
        if "eccezione_aperta" in cambio.indicatori:
            eccezioni_attive.add(chiave)
            yield (evento.id, *chiave, "apertura", cambio.emissione_ns)
        elif evento.tipo == CONSEGNA and chiave in eccezioni_attive:
            eccezioni_attive.remove(chiave)
            yield (evento.id, *chiave, "chiusura", cambio.emissione_ns)


def prepara_eventi(righe, con_registro):
    eccezioni_attive = set()
    for _, gruppo in groupby(righe, key=lambda riga: riga.transizione.evento.id):
        cambi = [riga.transizione for riga in gruppo]
        istante = cambi[0].emissione_ns
        stati = tuple((c.ordine, *valori_stato(c.stato.valori_riferimento())) for c in cambi)
        registro = tuple(movimenti_eccezioni(cambi, eccezioni_attive)) if con_registro else ()
        yield Lotto(istante, stati, registro)


def pubblicazioni(eventi, modo, finestra_ns, fase_ns):
    if modo == "event-driven":
        yield from eventi
        return

    def indice_finestra(lotto):
        return (lotto.istante_ns - fase_ns) // finestra_ns

    for indice, finestra in groupby(eventi, key=indice_finestra):
        ultimi_stati = {}
        registro = []
        for lotto in finestra:
            ultimi_stati.update((stato[0], stato) for stato in lotto.stati)
            if modo == "ibrido" and lotto.registro:
                yield Lotto(lotto.istante_ns, (), lotto.registro)
            else:
                registro.extend(lotto.registro)
        chiusura = fase_ns + (indice + 1) * finestra_ns
        yield Lotto(chiusura, tuple(ultimi_stati.values()), tuple(registro))


def prepara_transazioni(lotti):
    return [
        (
            [(*stato, lotto.istante_ns) for stato in lotto.stati],
            [(*record, lotto.istante_ns) for record in lotto.registro],
        )
        for lotto in lotti
    ]


def p95_ns(tempi):
    if not tempi:
        return None
    indice = (95 * len(tempi) + 99) // 100 - 1
    return sorted(tempi)[indice] / NS


def misura(database, transazioni, attesi_stati, atteso_registro):
    with closing(sqlite3.connect(database, isolation_level="IMMEDIATE")) as db:
        if db.execute("PRAGMA journal_mode = WAL").fetchone()[0] != "wal":
            raise RuntimeError("SQLite non ha attivato il journal WAL.")
        db.execute("PRAGMA synchronous = FULL")
        db.execute("PRAGMA wal_autocheckpoint = 0")
        db.executescript(SCHEMA)
        wal = database.with_name(f"{database.name}-wal")
        if db.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone() != (0, 0, 0):
            raise RuntimeError("Checkpoint iniziale incompleto.")

        inizio = time.perf_counter()
        cpu = time.process_time()
        for stati, registro in transazioni:
            with db:
                if stati:
                    db.executemany(SCRIVI_STATO_SQL, stati)
                if registro:
                    db.executemany("INSERT INTO registro_eccezioni VALUES (?, ?, ?, ?, ?, ?)", registro)
        byte_wal = wal.stat().st_size
        if db.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone() != (0, 0, 0):
            raise RuntimeError("Checkpoint finale incompleto.")
        tempo = time.perf_counter() - inizio
        cpu = time.process_time() - cpu

    # Rilettura da una nuova connessione, a misura conclusa.
    with closing(sqlite3.connect(database.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        stati = {
            riga[0]: riga[1:] for riga in db.execute("""
                SELECT ordine, previsti, consegnati, colli, prima, completa,
                       tentativi, eccezioni FROM stato_ordine
            """)
        }
        registro = {
            riga[:4]: riga[4:] for riga in db.execute("SELECT * FROM registro_eccezioni")
        }
    if stati != attesi_stati:
        raise ValueError(f"{database.name}: gli stati persistiti divergono dal riferimento SQL.")
    if registro != atteso_registro:
        raise ValueError(f"{database.name}: il registro persistito diverge dal piano verificato.")
    return {"tempo_secondi": tempo, "cpu_secondi": cpu, "wal_byte_pre_checkpoint": byte_wal}


def esegui(args, finestre_ns, fase_ns):
    eventi, stati_sql = carica(args.database)
    piano = pianifica(eventi, args.fattore)
    righe, _, _ = avvia_event_driven(piano, False)
    lotti_evento = list(prepara_eventi(righe, not args.solo_stati))
    stati_attesi = {ordine: valori_stato(stato) for ordine, stato in stati_sql.items()}
    completamenti = {
        r.transizione.ordine: r.transizione.emissione_ns for r in righe
        if "ordine_completo" in r.transizione.indicatori
    }
    registro_sql = set()
    if not args.solo_stati:
        uri = args.database.resolve().as_uri() + "?mode=ro"
        with closing(sqlite3.connect(uri, uri=True)) as db:
            registro_sql = set(db.execute(REGISTRO_SQL))

    scenari = {"event-driven": ("event-driven", 0)}
    for finestra in finestre_ns:
        secondi, nanosecondi = divmod(finestra, NS)
        durata = f"{secondi}.{nanosecondi:09d}".rstrip("0").rstrip(".")
        modi = ("micro-batch",) if args.solo_stati else ("micro-batch", "ibrido")
        for modo in modi:
            scenari[f"{modo}-{durata}s"] = (modo, finestra)

    riepilogo = {}
    configurazioni = {}
    for nome, (modo, finestra) in scenari.items():
        transazioni = prepara_transazioni(pubblicazioni(lotti_evento, modo, finestra, fase_ns))
        registro = {riga[:4]: riga[4:] for _, righe_registro in transazioni for riga in righe_registro}
        if registro.keys() != registro_sql:
            raise ValueError(f"{nome}: aperture o chiusure divergono dal riferimento SQL.")
        ritardi = defaultdict(list)
        for chiave, (emissione, visibilita) in registro.items():
            ritardi[chiave[-1]].append(visibilita - emissione)
        # La prima pubblicazione che contiene lo stato completo rende visibile il KPI.
        visibilita_completamenti = {}
        for stati, _ in transazioni:
            for stato in stati:
                if stato[5]:
                    visibilita_completamenti.setdefault(stato[0], stato[-1])
        if visibilita_completamenti.keys() != completamenti.keys():
            raise ValueError(f"{nome}: l'insieme dei completamenti visibili diverge dal replay.")
        riepilogo[nome] = {
            "finestra_secondi": finestra / NS,
            "transazioni": len(transazioni),
            "stati_scritti": sum(len(stati) for stati, _ in transazioni),
            "aperture_registrate": len(ritardi["apertura"]),
            "chiusure_registrate": len(ritardi["chiusura"]),
            "p95_visibilita_apertura_secondi_virtuali": p95_ns(ritardi["apertura"]),
            "p95_visibilita_chiusura_secondi_virtuali": p95_ns(ritardi["chiusura"]),
            "p95_visibilita_completamento_secondi_virtuali": p95_ns([
                visibilita_completamenti[ordine] - emissione
                for ordine, emissione in completamenti.items()
            ]),
            "prove": [],
        }
        configurazioni[nome] = (transazioni, registro)

    nomi = list(scenari)
    with TemporaryDirectory(prefix="benchmark-ocel-") as cartella:
        for numero in range(args.ripetizioni):
            # L'ordine di esecuzione ruota tra le ripetizioni.
            rotazione = numero % len(nomi)
            for nome in nomi[rotazione:] + nomi[:rotazione]:
                transazioni, registro = configurazioni[nome]
                misure = misura(Path(cartella) / f"{numero + 1}-{nome}.sqlite",
                                transazioni, stati_attesi, registro)
                riepilogo[nome]["prove"].append(misure)
            print(f"Ripetizione {numero + 1}/{args.ripetizioni} verificata", flush=True)

    for scenario in riepilogo.values():
        prove = scenario["prove"]
        scenario["mediane"] = {chiave: median(prova[chiave] for prova in prove) for chiave in prove[0]}
    return {
        "eventi": len(eventi), "fattore": args.fattore, "versione_sqlite": sqlite3.sqlite_version,
        "finestra_fase_secondi": fase_ns / NS,
        "ordini_verificati_per_prova": len(stati_attesi),
        "record_registro_verificati_per_prova": len(registro_sql),
        "durabilita": "SQLite WAL, synchronous=FULL, checkpoint TRUNCATE incluso",
        "perimetro_misura": "Scrittura e checkpoint su database nuovo con transazioni già preparate",
        "scenari": riepilogo,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", type=Path, default=Path("data/order-management.sqlite"))
    parser.add_argument("--output", type=Path, required=True, help="Nuovo file JSON con le misure.")
    parser.add_argument("--fattore", type=numero_positivo, default=60.0)
    parser.add_argument("--finestre-secondi", type=numero_positivo, nargs="+", default=[60, 300])
    parser.add_argument("--fase-secondi", type=float, default=0.0,
                        help="Spostamento dei confini delle finestre rispetto all'origine del replay.")
    parser.add_argument("--ripetizioni", type=int, default=5)
    parser.add_argument("--solo-stati", action="store_true", help="Confronta la sola scrittura degli stati.")
    args = parser.parse_args()
    if args.output.exists() or not args.output.parent.is_dir():
        parser.error("specificare un nuovo file di output in una directory esistente")
    if args.ripetizioni < 1:
        parser.error("serve almeno una ripetizione")
    finestre_ns = sorted({round(finestra * NS) for finestra in args.finestre_secondi})
    if finestre_ns[0] < 1:
        parser.error("la finestra minima è di un nanosecondo")
    if not 0 <= args.fase_secondi < finestre_ns[0] / NS:
        parser.error("la fase deve essere compresa fra zero e la finestra più breve (esclusa)")
    fase_ns = round(args.fase_secondi * NS)
    if fase_ns >= finestre_ns[0]:
        parser.error("la fase arrotondata deve essere inferiore alla finestra più breve")
    risultato = esegui(args, finestre_ns, fase_ns)
    with args.output.open("x", encoding="utf-8") as file:
        json.dump(risultato, file, ensure_ascii=False, indent=2)
        file.write("\n")
    print(f"Risultati: {args.output.resolve()}")


if __name__ == "__main__":
    main()
