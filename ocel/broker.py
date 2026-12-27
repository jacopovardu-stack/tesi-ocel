"""Broker HTTP locale per distribuire lo stesso log ai due percorsi OCEL."""

import argparse
import json
from math import log
from statistics import NormalDist
from bisect import bisect_right
from dataclasses import dataclass
from heapq import heappop, heappush
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from random import Random
from threading import Condition
from time import perf_counter_ns, process_time_ns
from urllib.request import ProxyHandler, Request, build_opener


EVENT_DRIVEN = "event-driven"
MICRO_BATCH = "micro-batch"
MS = 1_000_000
NS = 1_000_000_000
APRI_HTTP = build_opener(ProxyHandler({}))


# Mediana e P95 teorici in millisecondi reali per la lognormale.
PROFILI = {"baseline": (0, 0), "ordinario": (100, 500),
           "degradato": (500, 2500), "critico": (2000, 10000)}
DISTRIBUZIONI = ("lognormale", "uniforme")


def ritardi_ns(profilo, distribuzione, seme):
    # Flusso indipendente dal servizio FIFO, indicizzato in ordine di emissione.
    rng = Random(f"trasporto:{seme}")
    mediana, p95 = PROFILI[profilo]
    if mediana == 0:
        while True:
            yield 0
    if distribuzione == "uniforme":
        # Stessa mediana, coda diversa: il P95 uniforme è 1,9 volte la mediana.
        while True:
            yield round(rng.uniform(0, 2 * mediana) * MS)
    sigma = log(p95 / mediana) / NormalDist().inv_cdf(0.95)
    while True:
        yield round(rng.lognormvariate(log(mediana), sigma) * MS)


@dataclass(frozen=True)
class RitardoTrasporto:
    evento: str
    confine_ns: int
    attesa_ms: int


def risorse_processo():
    # Una sola lettura a fine lavoro, nel processo effettivo (non nel launcher Windows).
    import ctypes as ct

    cpu_ms = process_time_ns() / MS
    if not hasattr(ct, "windll"):
        return cpu_ms, None

    class Contatori(ct.Structure):
        # PROCESS_MEMORY_COUNTERS: due DWORD seguiti da otto SIZE_T.
        _fields_ = [("cb", ct.c_uint32), ("faults", ct.c_uint32),
                    ("peak_working_set", ct.c_size_t), ("altri", ct.c_size_t * 7)]

    dati = Contatori()
    dati.cb = ct.sizeof(dati)
    corrente = ct.c_void_p(-1)  # Pseudo-handle del processo chiamante.
    ok = ct.windll.psapi.GetProcessMemoryInfo(corrente, ct.byref(dati), dati.cb)
    return cpu_ms, dati.peak_working_set if ok else None


def richiesta(indirizzo, percorso, dati=None):
    corpo = json.dumps(dati).encode("utf-8") if dati is not None else None
    messaggio = Request(indirizzo + percorso, data=corpo, headers={"Content-Type": "application/json"})
    with APRI_HTTP.open(messaggio, timeout=10) as risposta:
        return json.load(risposta)


class Broker(ThreadingHTTPServer):
    def __init__(self, servizio_ms=(0, 0), seme=42, ritardo=None, *,
                 trasporto="baseline", distribuzione="lognormale", divisore=1):
        if not 0 < divisore < float("inf"):
            raise ValueError("Divisore dei ritardi non valido.")
        self.divisore = divisore
        if ritardo and trasporto != "baseline":
            raise ValueError("Il ritardo dimostrativo esclude il trasporto casuale.")
        super().__init__(("127.0.0.1", 0), Richieste)
        self.messaggi = []
        self.chiusure = []
        self.fine_servizio_ns = 0
        self.in_transito = []
        self.arrivi = []
        self.trasporto = trasporto != "baseline"
        self.ritardi = ritardi_ns(trasporto, distribuzione, seme)
        self.consegne = []
        self.prefisso_disponibile = 0
        self.disponibili_oltre_prefisso = set()
        self.posizioni = {EVENT_DRIVEN: 0, MICRO_BATCH: 0}
        self.nuovi_dati = Condition()
        self.servizio_ms = servizio_ms
        self.generatore = Random(seme)
        self.ritardo = ritardo
        self.posizione_trattenuta = None

    def durata_ns(self, campione_ns):
        # Si scala una sola volta, dopo il sorteggio e prima di pianificare la coda.
        return round(campione_ns / self.divisore)

    def aggiungi(self, messaggi):
        with self.nuovi_dati:
            ingresso = perf_counter_ns()
            for messaggio in messaggi:
                posizione = len(self.messaggi) + 1
                servizio = 0
                if "invio_ns" in messaggio and "evento" in messaggio:
                    servizio = self.durata_ns(self.generatore.randint(*self.servizio_ms) * MS)
                # La ricezione HTTP resta osservabile. Solo gli eventi live
                # subiscono trasporto simulato, mai storico o marcatori.
                if self.trasporto and "invio_ns" in messaggio:
                    ritardo = self.durata_ns(next(self.ritardi)) if "evento" in messaggio else 0
                    messaggio.update(posizione=posizione, ingresso_broker_ns=ingresso,
                                     servizio_broker_ns=servizio, ritardo_trasporto_ns=ritardo)
                    self.messaggi.append(messaggio)
                    heappush(self.arrivi, (ingresso + ritardo, posizione))
                    if "chiusura_ns" in messaggio:
                        self.chiusure.append(posizione)
                    continue
                disponibile = max(ingresso, self.fine_servizio_ns) + servizio
                self.fine_servizio_ns = disponibile
                messaggio["posizione"] = posizione
                if "invio_ns" in messaggio:
                    messaggio.update(
                        ingresso_broker_ns=ingresso, servizio_broker_ns=servizio,
                        disponibile_broker_ns=disponibile,
                    )
                self.messaggi.append(messaggio)
                if self.ritardo and messaggio.get("evento") == self.ritardo.evento:
                    self.posizione_trattenuta = posizione
                else:
                    heappush(self.in_transito, (disponibile, posizione))
                confine = messaggio.get("chiusura_ns")
                if confine is not None:
                    self.chiusure.append(posizione)
                    if self.ritardo and confine == self.ritardo.confine_ns:
                        self.pianifica_rilascio(disponibile)
            self.nuovi_dati.notify_all()
            return len(self.messaggi)

    def pianifica_rilascio(self, disponibile_confine):
        if self.posizione_trattenuta is None:
            return
        posizione = self.posizione_trattenuta
        messaggio = self.messaggi[posizione - 1]
        previsto = messaggio["disponibile_broker_ns"]
        rilascio = max(disponibile_confine, previsto) + max(1, self.durata_ns(self.ritardo.attesa_ms * MS))
        messaggio.update(disponibile_broker_ns=rilascio, ritardo_trasporto_ns=rilascio - previsto)
        heappush(self.in_transito, (rilascio, posizione))
        self.posizione_trattenuta = None

    def rendi_disponibili(self, adesso):
        # Assegnare il servizio solo dopo l'arrivo: un invio successivo
        # può superare uno precedente ancora in viaggio. A parità vince la sorgente.
        while self.arrivi and self.arrivi[0][0] <= adesso:
            arrivo, posizione = heappop(self.arrivi)
            m = self.messaggi[posizione - 1]
            self.fine_servizio_ns = max(arrivo, self.fine_servizio_ns) + m["servizio_broker_ns"]
            m["disponibile_broker_ns"] = self.fine_servizio_ns
            heappush(self.in_transito, (self.fine_servizio_ns, posizione))
        while self.in_transito and self.in_transito[0][0] <= adesso:
            _, posizione = heappop(self.in_transito)
            messaggio = self.messaggi[posizione - 1]
            messaggio["posizione_arrivo"] = len(self.consegne) + 1
            self.consegne.append(messaggio)
            self.disponibili_oltre_prefisso.add(posizione)
        while self.prefisso_disponibile + 1 in self.disponibili_oltre_prefisso:
            self.prefisso_disponibile += 1
            self.disponibili_oltre_prefisso.remove(self.prefisso_disponibile)

    # Vedere il marcatore di chiusura non basta. Devono essere disponibili anche tutte le posizioni precedenti.
    def lotto_pronto(self, dopo):
        indice = bisect_right(self.chiusure, dopo)
        if indice < len(self.chiusure) and self.chiusure[indice] <= self.prefisso_disponibile:
            return self.messaggi[dopo:self.chiusure[indice]]
        return []

    def leggi(self, percorso, dopo):
        with self.nuovi_dati:
            # Il cursore di lettura conferma il prefisso iniziale prima del replay.
            self.posizioni[percorso] = max(self.posizioni[percorso], dopo)
            self.nuovi_dati.notify_all()
            scadenza = perf_counter_ns() + NS
            while True:
                adesso = perf_counter_ns()
                self.rendi_disponibili(adesso)
                messaggi = self.lotto_pronto(dopo) if percorso == MICRO_BATCH else self.consegne[dopo:]
                if messaggi:
                    return messaggi
                attendi_fino = scadenza
                if self.arrivi:
                    attendi_fino = min(attendi_fino, self.arrivi[0][0])
                if self.in_transito:
                    attendi_fino = min(attendi_fino, self.in_transito[0][0])
                residuo = attendi_fino - adesso
                if residuo <= 0:
                    return []
                self.nuovi_dati.wait(residuo / NS)

    def consumatori_pronti(self, posizione):
        with self.nuovi_dati:
            return self.nuovi_dati.wait_for(lambda: min(self.posizioni.values()) >= posizione, timeout=1)


class Richieste(BaseHTTPRequestHandler):
    def log_message(self, formato, *argomenti):
        pass

    def rispondi(self, valore):
        corpo = json.dumps(valore).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(corpo)))
        self.end_headers()
        self.wfile.write(corpo)

    def do_GET(self):
        if self.path == "/risorse":
            self.rispondi(risorse_processo())
            return
        percorso, _, valore = self.path.lstrip("/").partition("/")
        if (percorso != "pronti" and percorso not in self.server.posizioni) or not valore.isascii() or not valore.isdecimal():
            self.send_error(404)
            return
        posizione = int(valore)
        if percorso == "pronti":
            self.rispondi(self.server.consumatori_pronti(posizione))
        else:
            self.rispondi(self.server.leggi(percorso, posizione))

    def do_POST(self):
        if self.path != "/messaggi":
            self.send_error(404)
            return
        try:
            lunghezza = int(self.headers.get("Content-Length", "0"))
            if not 0 < lunghezza <= 16 * 1024 * 1024:
                raise ValueError
            messaggi = json.loads(self.rfile.read(lunghezza))
            if not isinstance(messaggi, list) or not all(isinstance(m, dict) for m in messaggi):
                raise ValueError
        except ValueError:
            self.send_error(400)
            return
        self.rispondi(self.server.aggiungi(messaggi))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--servizio-ms", nargs=2, type=int, default=(0, 0), metavar=("MIN", "MAX"))
    parser.add_argument("--seme", type=int, default=42)
    parser.add_argument("--trasporto", choices=PROFILI, default="baseline")
    parser.add_argument("--distribuzione", choices=DISTRIBUZIONI, default="lognormale")
    parser.add_argument("--divisore", type=float, default=1)
    parser.add_argument("--trattieni", nargs=3, metavar=("EVENTO", "CONFINE_NS", "ATTESA_MS"))
    args = parser.parse_args()
    minimo, massimo = args.servizio_ms
    if not 0 <= minimo <= massimo:
        parser.error("I tempi di servizio devono essere ordinati e non negativi.")
    ritardo = None
    if args.trattieni:
        evento, confine, attesa = args.trattieni
        try:
            ritardo = RitardoTrasporto(evento, int(confine), int(attesa))
        except ValueError:
            parser.error("Il confine e l'attesa devono essere interi.")
        if ritardo.confine_ns <= 0 or ritardo.attesa_ms <= 0:
            parser.error("Il confine e l'attesa devono essere maggiori di zero.")
    with Broker(args.servizio_ms, args.seme, ritardo, trasporto=args.trasporto,
                distribuzione=args.distribuzione, divisore=args.divisore) as broker:
        host, porta = broker.server_address
        print(f"http://{host}:{porta}", flush=True)
        broker.serve_forever()
