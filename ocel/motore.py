"""Lettura degli eventi OCEL e aggiornamento dello stato degli ordini."""

from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timezone


APERTURA = "place order"
CREAZIONE = "create package"
FALLIMENTO = "failed delivery"
CONSEGNA = "package delivered"
PRIORITA = {APERTURA: 0, CREAZIONE: 1, FALLIMENTO: 3, CONSEGNA: 4}


def utc(istante):
    if istante is None:
        return None
    data = datetime.fromisoformat(istante)
    if data.tzinfo is None:
        raise ValueError(f"Timestamp senza fuso: {istante}")
    return data.astimezone(timezone.utc)


def iso(data):
    return data.isoformat() if data is not None else None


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


def normalizza_stati(righe):
    return {
        ordine: (attesi, consegnati, colli, iso(utc(prima)), iso(utc(completa)), tentativi, eccezioni)
        for ordine, attesi, consegnati, colli, prima, completa, tentativi, eccezioni in righe
    }


@dataclass(frozen=True)
class Evento:
    id: str
    tipo: str
    storico: datetime
    articoli: tuple
    oggetto: str | None
    relazioni: tuple = ()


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


def unico(relazioni, ruolo, evento):
    valori = relazioni.get(ruolo, ())
    if len(valori) != 1:
        raise ValueError(f"{evento}: atteso un solo oggetto con ruolo {ruolo}")
    return next(iter(valori))


def leggi_eventi(db, *, sql_server=False):
    schema = "dbo." if sql_server else ""
    orario = "ocel_time"
    if sql_server:
        # pyodbc non legge direttamente datetimeoffset. Restituiamo ISO 8601 in UTC.
        orario = "CONVERT(varchar(19), CAST(SWITCHOFFSET(ocel_time, '+00:00') AS datetime2(0)), 126) + 'Z'"
    relazioni = defaultdict(lambda: defaultdict(set))
    tipi_oggetto = dict((oid, tipo) for oid, tipo in db.execute(
        f"SELECT ocel_id, ocel_type FROM {schema}[object]"
    ))
    for evento, ruolo, oggetto in db.execute(f"""
        SELECT ocel_event_id, ocel_qualifier, ocel_object_id FROM {schema}[event_object]
    """):
        if oggetto not in tipi_oggetto:
            raise ValueError(f"{evento}: oggetto sconosciuto {oggetto}")
        relazioni[evento][ruolo].add(oggetto)

    eventi = []
    for tipo, tabella in db.execute(f"SELECT ocel_type, ocel_type_map FROM {schema}[event_map_type]").fetchall():
        if not tabella.isascii() or not tabella.isalnum():
            raise ValueError(f"Suffisso non valido nella mappa OCEL: {tabella}")
        query = f"SELECT ocel_id, {orario} FROM {schema}[event_{tabella}]"
        for evento, storico in db.execute(query):
            oggetti = relazioni.get(evento, {})
            ruolo = {
                APERTURA: "order", CREAZIONE: "creates",
                FALLIMENTO: "shipped package", CONSEGNA: "shipped package",
            }.get(tipo)
            oggetto = unico(oggetti, ruolo, evento) if ruolo else None
            legami = tuple(sorted(
                (oid, tipi_oggetto[oid], qualifica)
                for qualifica, ids in oggetti.items() for oid in ids
            ))
            articoli = tuple(sorted(oggetti.get("item", ()))) if ruolo else ()
            eventi.append(Evento(evento, tipo, utc(storico), articoli, oggetto, legami))

    tipi_eventi = {evento.id: evento.tipo for evento in eventi}
    registro = {eid: tipo for eid, tipo in db.execute(f"SELECT ocel_id, ocel_type FROM {schema}[event]")}
    if len(tipi_eventi) != len(eventi) or tipi_eventi != registro:
        raise ValueError("Gli eventi tipizzati e il registro event non coincidono.")
    if not eventi:
        raise ValueError("Il dataset non contiene eventi.")
    eventi.sort(key=lambda e: (e.storico, PRIORITA.get(e.tipo, 2), e.id))
    return eventi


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
