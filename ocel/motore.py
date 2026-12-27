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
            self.prima, self.completa, self.tentativi, len(self.eccezioni),
        )


@dataclass(frozen=True)
class Stato:
    previsti: int
    consegnati: int
    colli: int
    prima: datetime | None
    completa: datetime | None
    tentativi: int
    eccezioni: int

    def valori_sql(self):
        return (
            self.previsti, self.consegnati, self.colli, iso(self.prima), iso(self.completa),
            self.tentativi, self.eccezioni,
        )


@dataclass(frozen=True)
class Transizione:
    ordine: str
    stato: Stato
    movimento: str | None = None


def unico(relazioni, ruolo, evento):
    valori = relazioni.get(ruolo, ())
    if len(valori) != 1:
        raise ValueError(f"{evento}: atteso un solo oggetto con ruolo {ruolo}")
    return next(iter(valori))


# A parità di tempo storico serve un ordine stabile per assegnare le stesse posizioni in ogni replica.
def leggi_eventi(db):
    # pyodbc non legge direttamente datetimeoffset. Restituiamo ISO 8601 in UTC.
    orario = "CONVERT(varchar(19), CAST(SWITCHOFFSET(ocel_time, '+00:00') AS datetime2(0)), 126) + 'Z'"
    relazioni = defaultdict(lambda: defaultdict(set))
    tipi_oggetto = dict((oid, tipo) for oid, tipo in db.execute(
        "SELECT ocel_id, ocel_type FROM dbo.[object]"
    ))
    for evento, ruolo, oggetto in db.execute("""
        SELECT ocel_event_id, ocel_qualifier, ocel_object_id FROM dbo.[event_object]
    """):
        if oggetto not in tipi_oggetto:
            raise ValueError(f"{evento}: oggetto sconosciuto {oggetto}")
        relazioni[evento][ruolo].add(oggetto)

    eventi = []
    for tipo, tabella in db.execute("SELECT ocel_type, ocel_type_map FROM dbo.[event_map_type]").fetchall():
        if not tabella.isascii() or not tabella.isalnum():
            raise ValueError(f"Suffisso non valido nella mappa OCEL: {tabella}")
        query = f"SELECT ocel_id, {orario} FROM dbo.[event_{tabella}]"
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
    registro = {eid: tipo for eid, tipo in db.execute("SELECT ocel_id, ocel_type FROM dbo.[event]")}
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

    # Un collo può interessare più ordini. I movimenti per ordine non vanno contati come tentativi sul collo.
    def applica(self, evento):
        if evento.tipo == APERTURA:
            return [self.apri_ordine(evento)]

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
            movimento = self.aggiorna_ordine(ordine, evento, per_ordine[id_ordine])
            dopo = ordine.snapshot()
            if dopo != prima:
                modifiche.append(Transizione(id_ordine, dopo, movimento))
        return modifiche

    def apri_ordine(self, evento):
        articoli = frozenset(evento.articoli)
        if evento.oggetto in self.ordini or not articoli or articoli & self.ordine_per_articolo.keys():
            raise ValueError(f"{evento.id}: ordine ripetuto, vuoto o con articoli gia assegnati.")
        ordine = Ordine(articoli)
        self.ordini[evento.oggetto] = ordine
        self.ordine_per_articolo.update(dict.fromkeys(articoli, evento.oggetto))
        return Transizione(evento.oggetto, ordine.snapshot())

    @staticmethod
    def aggiorna_ordine(ordine, evento, articoli):
        collo = evento.oggetto
        if evento.tipo == CREAZIONE:
            ordine.colli.add(collo)
            return None
        if evento.tipo == FALLIMENTO:
            apertura = collo not in ordine.eccezioni
            ordine.tentativi += 1
            ordine.eccezioni.add(collo)
            return "apertura" if apertura else None

        ordine.consegnati.update(articoli)
        chiusura = collo in ordine.eccezioni
        ordine.eccezioni.discard(collo)
        if ordine.prima is None:
            ordine.prima = evento.storico
        if ordine.completa is None and ordine.consegnati == ordine.previsti:
            ordine.completa = evento.storico
        return "chiusura" if chiusura else None
