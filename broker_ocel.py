"""Broker HTTP locale per distribuire lo stesso log ai due percorsi OCEL."""

import argparse
import json
from bisect import bisect_right
from dataclasses import dataclass
from heapq import heappop, heappush
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from random import Random
from threading import Condition
from time import perf_counter_ns
from urllib.request import ProxyHandler, Request, build_opener


EVENT_DRIVEN = "event-driven"
MICRO_BATCH = "micro-batch"
RAW = "raw"
MS = 1_000_000
NS = 1_000_000_000
APRI_HTTP = build_opener(ProxyHandler({}))


@dataclass(frozen=True)
class RitardoTrasporto:
    evento: str
    confine_ns: int
    attesa_ms: int


def richiesta(indirizzo, percorso, dati=None):
    corpo = json.dumps(dati).encode("utf-8") if dati is not None else None
    messaggio = Request(indirizzo + percorso, data=corpo, headers={"Content-Type": "application/json"})
    with APRI_HTTP.open(messaggio, timeout=10) as risposta:
        return json.load(risposta)


class Broker(ThreadingHTTPServer):
    def __init__(self, servizio_ms=(0, 0), seme=42, ritardo=None, raw=False):
        super().__init__(("127.0.0.1", 0), Richieste)
        self.messaggi = []
        self.chiusure = []
        self.fine_servizio_ns = 0
        self.in_transito = []
        self.consegne = []
        self.prefisso_disponibile = 0
        self.disponibili_oltre_prefisso = set()
        self.posizioni = {EVENT_DRIVEN: 0, MICRO_BATCH: 0}
        if raw:
            self.posizioni[RAW] = 0
        self.nuovi_dati = Condition()
        self.servizio_ms = servizio_ms
        self.generatore = Random(seme)
        self.ritardo = ritardo
        self.posizione_trattenuta = None

    def aggiungi(self, messaggi):
        with self.nuovi_dati:
            ingresso = perf_counter_ns()
            for messaggio in messaggi:
                posizione = len(self.messaggi) + 1
                servizio = 0
                if "invio_ns" in messaggio and "evento" in messaggio:
                    servizio = self.generatore.randint(*self.servizio_ms) * MS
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
        rilascio = max(disponibile_confine, previsto) + self.ritardo.attesa_ms * MS
        messaggio.update(disponibile_broker_ns=rilascio, ritardo_trasporto_ns=rilascio - previsto)
        heappush(self.in_transito, (rilascio, posizione))
        self.posizione_trattenuta = None

    def rendi_disponibili(self, adesso):
        while self.in_transito and self.in_transito[0][0] <= adesso:
            _, posizione = heappop(self.in_transito)
            messaggio = self.messaggi[posizione - 1]
            messaggio["posizione_arrivo"] = len(self.consegne) + 1
            self.consegne.append(messaggio)
            self.disponibili_oltre_prefisso.add(posizione)
        while self.prefisso_disponibile + 1 in self.disponibili_oltre_prefisso:
            self.prefisso_disponibile += 1
            self.disponibili_oltre_prefisso.remove(self.prefisso_disponibile)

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
    parser.add_argument("--raw", action="store_true")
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
    with Broker(args.servizio_ms, args.seme, ritardo, args.raw) as broker:
        host, porta = broker.server_address
        print(f"http://{host}:{porta}", flush=True)
        broker.serve_forever()
