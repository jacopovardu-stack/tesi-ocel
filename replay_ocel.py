"""Replay di Order Management OCEL 2.0 v3 con confronto event-driven/micro-batch.

Il clock virtuale misura il ritardo dovuto alla frequenza di pubblicazione.
Il clock reale usa il tempo monotono e misura questo prototipo a processo singolo.
"""

import argparse
import csv
import json
import math
import sqlite3
import time
from collections import Counter, defaultdict
from contextlib import closing
from dataclasses import dataclass, field, replace
from datetime import datetime, timezone
from itertools import groupby
from pathlib import Path
from statistics import median

NS = 1_000_000_000
APERTURA = "place order"
CREAZIONE = "create package"
FALLIMENTO = "failed delivery"
CONSEGNA = "package delivered"
PRIORITA = {APERTURA: 0, CREAZIONE: 1, FALLIMENTO: 3, CONSEGNA: 4}

# Riferimento a consuntivo. Usa le relazioni statiche OCEL: il replay ricava
# invece gli articoli e le associazioni dai singoli eventi man mano che arrivano.
RIFERIMENTO_SQL = """
WITH consegne AS (
    SELECT r.ocel_object_id AS collo, MIN(e.ocel_time) AS prima_consegna
    FROM event_packagedelivered e
    JOIN event_object r ON r.ocel_event_id = e.ocel_id
    WHERE r.ocel_qualifier = 'shipped package'
    GROUP BY r.ocel_object_id
),
fallimenti AS (
    SELECT r.ocel_object_id AS collo, COUNT(*) AS tentativi,
           MAX(e.ocel_time) AS ultimo_fallimento
    FROM event_faileddelivery e
    JOIN event_object r ON r.ocel_event_id = e.ocel_id
    WHERE r.ocel_qualifier = 'shipped package'
    GROUP BY r.ocel_object_id
),
articoli AS (
    SELECT a.ocel_source_id AS ordine, a.ocel_target_id AS articolo,
           c.ocel_source_id AS collo, d.prima_consegna
    FROM object_object a
    LEFT JOIN object_object c
        ON c.ocel_target_id = a.ocel_target_id AND c.ocel_qualifier = 'contains'
    LEFT JOIN consegne d ON d.collo = c.ocel_source_id
    WHERE a.ocel_qualifier = 'comprises'
),
colli_per_ordine AS (
    SELECT DISTINCT ordine, collo FROM articoli WHERE collo IS NOT NULL
),
eccezioni_per_ordine AS (
    SELECT c.ordine, SUM(f.tentativi) AS tentativi,
           SUM(CASE WHEN d.prima_consegna IS NULL OR f.ultimo_fallimento > d.prima_consegna
                    THEN 1 ELSE 0 END) AS eccezioni
    FROM colli_per_ordine c
    JOIN fallimenti f ON f.collo = c.collo
    LEFT JOIN consegne d ON d.collo = c.collo
    GROUP BY c.ordine
)
SELECT a.ordine, COUNT(*) AS previsti, COUNT(a.prima_consegna) AS consegnati,
       COUNT(DISTINCT a.collo) AS colli, MIN(a.prima_consegna),
       CASE WHEN COUNT(*) = COUNT(a.prima_consegna) THEN MAX(a.prima_consegna) END,
       COALESCE(f.tentativi, 0), COALESCE(f.eccezioni, 0)
FROM articoli a
LEFT JOIN eccezioni_per_ordine f ON f.ordine = a.ordine
GROUP BY a.ordine, f.tentativi, f.eccezioni
ORDER BY a.ordine
"""


def utc(istante):
    if istante is None:
        return None
    data = datetime.fromisoformat(istante)
    if data.tzinfo is None:
        raise ValueError(f"Timestamp senza fuso: {istante}")
    return data.astimezone(timezone.utc)


def iso(data):
    return data.isoformat() if data is not None else ""


@dataclass(frozen=True)
class Evento:
    id: str
    tipo: str
    storico: datetime
    articoli: tuple
    oggetto: str | None


@dataclass
class Ordine:
    previsti: frozenset
    consegnati: set = field(default_factory=set)
    colli: set = field(default_factory=set)
    eccezioni: set = field(default_factory=set)
    tentativi: int = 0
    prima: datetime | None = None
    completa: datetime | None = None

    def snapshot(self):
        return Stato(
            len(self.previsti), len(self.consegnati), len(self.colli),
            self.prima, self.completa, self.tentativi, frozenset(self.eccezioni),
        )


@dataclass(frozen=True)
class Stato:
    previsti: int
    consegnati: int
    colli: int
    prima: datetime | None
    completa: datetime | None
    tentativi: int
    eccezioni: frozenset

    def valori_riferimento(self):
        return (
            self.previsti, self.consegnati, self.colli, self.prima, self.completa,
            self.tentativi, len(self.eccezioni),
        )


@dataclass(frozen=True)
class Transizione:
    evento: Evento
    ordine: str
    stato: Stato
    emissione_ns: int
    indicatori: tuple


@dataclass(frozen=True)
class RigaReplay:
    transizione: Transizione
    pubblicazione_ns: int
    pubblicata: bool
    indicatori_visibili: tuple


def unico(relazioni, ruolo, evento):
    valori = relazioni.get(ruolo, ())
    if len(valori) != 1:
        raise ValueError(f"{evento}: atteso un solo oggetto con ruolo {ruolo}")
    return next(iter(valori))


def carica(database):
    with closing(sqlite3.connect(database.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        relazioni = defaultdict(lambda: defaultdict(set))
        for evento, ruolo, oggetto in db.execute("""
            SELECT r.ocel_event_id, r.ocel_qualifier, r.ocel_object_id
            FROM event_object r JOIN event e ON e.ocel_id = r.ocel_event_id
            WHERE e.ocel_type IN ('place order', 'create package', 'failed delivery', 'package delivered')
              AND r.ocel_qualifier IN ('order', 'item', 'creates', 'shipped package')
        """):
            relazioni[evento][ruolo].add(oggetto)

        eventi = []
        for tipo, tabella in db.execute("SELECT ocel_type, ocel_type_map FROM event_map_type"):
            if not tabella.isascii() or not tabella.isalnum():
                raise ValueError(f"Suffisso non valido nella mappa OCEL: {tabella}")
            for evento, storico in db.execute(f'SELECT ocel_id, ocel_time FROM "event_{tabella}"'):
                oggetti = relazioni.get(evento, {})
                ruolo = {
                    APERTURA: "order", CREAZIONE: "creates",
                    FALLIMENTO: "shipped package", CONSEGNA: "shipped package",
                }.get(tipo)
                oggetto = unico(oggetti, ruolo, evento) if ruolo else None
                eventi.append(Evento(evento, tipo, utc(storico), tuple(oggetti.get("item", ())), oggetto))

        tipi_eventi = {evento.id: evento.tipo for evento in eventi}
        if len(tipi_eventi) != len(eventi) or tipi_eventi != dict(db.execute("SELECT * FROM event")):
            raise ValueError("Gli eventi tipizzati e il registro event non coincidono.")
        riferimento = {
            ordine: (attesi, consegnati, colli, utc(prima), utc(completa), tentativi, eccezioni)
            for ordine, attesi, consegnati, colli, prima, completa, tentativi, eccezioni
            in db.execute(RIFERIMENTO_SQL)
        }
    if not eventi:
        raise ValueError("Il dataset non contiene eventi.")
    eventi.sort(key=lambda e: (e.storico, PRIORITA.get(e.tipo, 2), e.id))
    return eventi, riferimento


class Motore:
    def __init__(self):
        self.ordini = {}
        self.ordine_per_articolo = {}
        self.articoli_per_collo = {}

    def applica(self, evento, emissione_ns):
        if evento.tipo == APERTURA:
            return [self.apri_ordine(evento, emissione_ns)]

        if evento.tipo == CREAZIONE:
            if evento.oggetto in self.articoli_per_collo or not evento.articoli:
                raise ValueError(f"{evento.id}: creazione collo ripetuta o senza articoli.")
            per_ordine = defaultdict(set)
            for articolo in evento.articoli:
                per_ordine[self.ordine_per_articolo[articolo]].add(articolo)
            self.articoli_per_collo[evento.oggetto] = per_ordine
        elif evento.tipo in (FALLIMENTO, CONSEGNA):
            per_ordine = self.articoli_per_collo[evento.oggetto]
        else:
            return []

        modifiche = []
        for id_ordine in sorted(per_ordine):
            ordine = self.ordini[id_ordine]
            prima = ordine.snapshot()
            indicatori = self.aggiorna_ordine(ordine, evento, per_ordine[id_ordine])
            dopo = ordine.snapshot()
            if dopo != prima:
                modifiche.append(Transizione(evento, id_ordine, dopo, emissione_ns, indicatori))
        return modifiche

    def apri_ordine(self, evento, emissione_ns):
        articoli = frozenset(evento.articoli)
        if evento.oggetto in self.ordini or not articoli or articoli & self.ordine_per_articolo.keys():
            raise ValueError(f"{evento.id}: ordine ripetuto, vuoto o con articoli gia assegnati.")
        ordine = Ordine(articoli)
        self.ordini[evento.oggetto] = ordine
        self.ordine_per_articolo.update(dict.fromkeys(articoli, evento.oggetto))
        return Transizione(evento, evento.oggetto, ordine.snapshot(), emissione_ns, ())

    @staticmethod
    def aggiorna_ordine(ordine, evento, articoli):
        collo = evento.oggetto
        if evento.tipo == CREAZIONE:
            ordine.colli.add(collo)
            return ()
        if evento.tipo == FALLIMENTO:
            apertura = collo not in ordine.eccezioni
            ordine.tentativi += 1
            ordine.eccezioni.add(collo)
            return ("eccezione_aperta",) if apertura else ()

        ordine.consegnati.update(articoli)
        ordine.eccezioni.discard(collo)
        indicatori = []
        if ordine.prima is None:
            ordine.prima = evento.storico
            indicatori.append("prima_consegna")
        if ordine.completa is None and ordine.consegnati == ordine.previsti:
            ordine.completa = evento.storico
            indicatori.append("ordine_completo")
        return tuple(indicatori)


class Clock:
    def __init__(self, reale):
        self.reale = reale
        self.inizio = time.perf_counter_ns()

    def raggiungi(self, pianificato):
        if not self.reale:
            return pianificato
        residuo = pianificato - (time.perf_counter_ns() - self.inizio)
        while residuo > 0:
            time.sleep(residuo / NS)
            residuo = pianificato - (time.perf_counter_ns() - self.inizio)
        return self.adesso(pianificato)

    def adesso(self, pianificato):
        return time.perf_counter_ns() - self.inizio if self.reale else pianificato


def pianifica(eventi, fattore):
    origine = eventi[0].storico
    return [(round((e.storico - origine).total_seconds() * NS / fattore), e) for e in eventi]


def avvia_event_driven(piano, reale):
    motore = Motore()
    clock = Clock(reale)
    righe = []
    for pianificato, evento in piano:
        emissione = clock.raggiungi(pianificato)
        cambi = motore.applica(evento, emissione)
        pubblicazione = clock.adesso(pianificato)
        righe.extend(RigaReplay(cambio, pubblicazione, True, cambio.indicatori) for cambio in cambi)
    return righe, motore.ordini, len(piano)


def indicatori_visibili(cambi, ultimi):
    # L'apertura fallita resta visibile solo se questo specifico tentativo
    # ha aperto l'eccezione ancora attiva alla pubblicazione.
    aperture_attive = {}
    for cambio in cambi:
        chiave = (cambio.ordine, cambio.evento.oggetto)
        if "eccezione_aperta" in cambio.indicatori:
            aperture_attive[chiave] = cambio.evento.id
        elif cambio.evento.tipo == CONSEGNA:
            aperture_attive.pop(chiave, None)

    for cambio in cambi:
        chiave = (cambio.ordine, cambio.evento.oggetto)
        indicatori = tuple(
            nome for nome in cambio.indicatori
            if nome != "eccezione_aperta" or aperture_attive.get(chiave) == cambio.evento.id
        )
        yield cambio, ultimi[cambio.ordine] is cambio, indicatori


def avvia_micro_batch(piano, finestra_ns, reale):
    motore = Motore()
    clock = Clock(reale)
    righe = []
    finestre = 0
    for finestra, elementi in groupby(piano, key=lambda voce: voce[0] // finestra_ns):
        buffer = [(evento, clock.raggiungi(pianificato)) for pianificato, evento in elementi]
        confine = (finestra + 1) * finestra_ns
        clock.raggiungi(confine)
        cambi = [
            cambio for evento, emissione in buffer
            for cambio in motore.applica(evento, emissione)
        ]
        pubblicazione = clock.adesso(confine)
        ultimi = {cambio.ordine: cambio for cambio in cambi}
        righe.extend(
            RigaReplay(cambio, pubblicazione, pubblicata, indicatori)
            for cambio, pubblicata, indicatori in indicatori_visibili(cambi, ultimi)
        )
        finestre += 1
    return righe, motore.ordini, finestre


def verifica(riferimento, risultati):
    for modo, (_, ordini, _) in risultati.items():
        effettivo = {chiave: ordine.snapshot().valori_riferimento() for chiave, ordine in ordini.items()}
        errori = sorted(
            chiave for chiave in riferimento.keys() | effettivo.keys()
            if riferimento.get(chiave) != effettivo.get(chiave)
        )
        if errori:
            chiave = errori[0]
            raise ValueError(
                f"{modo}: {len(errori)} ordini divergono dal riferimento. "
                f"{chiave}: atteso {riferimento.get(chiave)}, ottenuto {effettivo.get(chiave)}"
            )

    ed = [r.transizione for r in risultati["event-driven"][0]]
    mb = [r.transizione for r in risultati["micro-batch"][0]]
    if [replace(r, emissione_ns=0) for r in ed] != [replace(r, emissione_ns=0) for r in mb]:
        raise ValueError("Le due modalita producono transizioni logiche diverse.")

    attesi = {
        "deliver_p-660012": (5, 4, 1, 0),
        "fail_p-660026_5": (5, 4, 2, 1),
        "deliver_p-660026": (5, 5, 2, 0),
    }
    caso = {
        r.evento.id: (r.stato.previsti, r.stato.consegnati, r.stato.colli, len(r.stato.eccezioni))
        for r in ed if r.ordine == "o-990018" and r.evento.id in attesi
    }
    if caso != attesi:
        raise ValueError(f"Il caso o-990018 non corrisponde al riferimento: {caso}")


def statistiche(righe, indicatore):
    attesi = [r for r in righe if indicatore in r.transizione.indicatori]
    tempi = sorted(
        (r.pubblicazione_ns - r.transizione.emissione_ns) / NS
        for r in attesi if indicatore in r.indicatori_visibili
    )
    return {
        "totale": len(attesi), "visibili": len(tempi), "non_visibili": len(attesi) - len(tempi),
        "mediana_secondi": median(tempi) if tempi else None,
        "p95_secondi": tempi[math.ceil(0.95 * len(tempi)) - 1] if tempi else None,
    }


def esporta(output, modo, righe):
    colonne = (
        "evento", "tipo", "ordine", "collo", "storico_utc", "emissione_secondi",
        "visibilita_stato_secondi", "visibilita_indicatori_secondi", "pubblicata",
        "articoli_attesi", "articoli_consegnati", "colli_noti", "prima_consegna_utc",
        "completamento_utc", "tentativi_falliti", "colli_in_eccezione",
        "indicatori_generati", "indicatori_visibili",
    )
    with (output / f"{modo}.csv").open("w", newline="", encoding="utf-8-sig") as file:
        csv_out = csv.writer(file, delimiter=";")
        csv_out.writerow(colonne)
        for riga in righe:
            cambio = riga.transizione
            evento, stato = cambio.evento, cambio.stato
            csv_out.writerow((
                evento.id, evento.tipo, cambio.ordine, evento.oggetto if evento.tipo != APERTURA else "",
                iso(evento.storico), cambio.emissione_ns / NS,
                riga.pubblicazione_ns / NS if riga.pubblicata else "",
                riga.pubblicazione_ns / NS if riga.indicatori_visibili else "",
                int(riga.pubblicata), stato.previsti, stato.consegnati, stato.colli,
                iso(stato.prima), iso(stato.completa), stato.tentativi, "|".join(sorted(stato.eccezioni)),
                "|".join(cambio.indicatori), "|".join(riga.indicatori_visibili),
            ))


def numero_positivo(valore):
    numero = float(valore)
    if numero <= 0 or not math.isfinite(numero):
        raise argparse.ArgumentTypeError("specificare un numero finito maggiore di zero")
    return numero


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", type=Path, default=Path("data/order-management.sqlite"))
    parser.add_argument("--output", type=Path, default=Path("risultati-replay"),
                        help="Directory nuova in cui salvare CSV e riepilogo.")
    parser.add_argument("--fattore", type=numero_positivo, default=60.0,
                        help="Accelerazione rispetto al tempo storico. Default 60.")
    parser.add_argument("--finestra-secondi", type=numero_positivo, default=60.0,
                        help="Durata della finestra sul clock di replay. Default 60 secondi.")
    parser.add_argument("--clock", choices=("virtuale", "reale"), default="virtuale")
    args = parser.parse_args()
    if args.output.exists():
        parser.error(f"la directory di output esiste gia: {args.output}")
    finestra_ns = round(args.finestra_secondi * NS)
    if finestra_ns < 1:
        parser.error("la finestra minima e di un nanosecondo")

    eventi, riferimento = carica(args.database)
    piano = pianifica(eventi, args.fattore)
    reale = args.clock == "reale"
    print(f"Eventi: {len(eventi):,} | Orizzonte del replay: {piano[-1][0] / NS:.3f} s",
          flush=True)
    risultati = {
        "event-driven": avvia_event_driven(piano, reale),
        "micro-batch": avvia_micro_batch(piano, finestra_ns, reale),
    }
    verifica(riferimento, risultati)

    riepilogo = {
        "clock": args.clock, "fattore": args.fattore,
        "finestra_secondi": args.finestra_secondi,
        "origine_storica_utc": iso(eventi[0].storico),
        "fine_storica_utc": iso(eventi[-1].storico),
        "orizzonte_replay_secondi": piano[-1][0] / NS,
        "eventi": len(eventi), "eventi_per_tipo": dict(sorted(Counter(e.tipo for e in eventi).items())),
        "ordini_verificati": len(riferimento),
        "ordini_multicollo": sum(valori[2] > 1 for valori in riferimento.values()),
        "caso_o-990018": "PASS", "riferimento_sql": "PASS", "modalita": {},
    }
    args.output.mkdir(parents=True, exist_ok=False)
    for modo, (righe, _, unita) in risultati.items():
        esporta(args.output, modo, righe)
        riepilogo["modalita"][modo] = {
            "eventi_o_finestre_elaborate": unita,
            "transizioni_logiche": len(righe),
            "stati_pubblicati": sum(r.pubblicata for r in righe),
            "indicatori": {
                nome: statistiche(righe, nome)
                for nome in ("prima_consegna", "ordine_completo", "eccezione_aperta")
            },
        }
    with (args.output / "riepilogo.json").open("w", encoding="utf-8") as file:
        json.dump(riepilogo, file, ensure_ascii=False, indent=2)
        file.write("\n")
    print(f"PASS - {len(riferimento):,} ordini concordano con il riferimento SQL in entrambe le modalita.")
    print(f"Risultati: {args.output.resolve()}")


if __name__ == "__main__":
    main()
