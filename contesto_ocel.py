"""Disponibilità temporale di attributi e legami di Order Management v3."""

from collections import defaultdict
from dataclasses import dataclass, field
from decimal import Decimal

from replay_ocel import utc


# Tipo evento, ruolo della sorgente e ruolo della destinazione.
EVIDENZE = {
    "places": ("place order", "customer", "order"),
    "comprises": ("place order", "order", "item"),
    "is a": ("pick item", "item", "product"),
    "contains": ("create package", "creates", "item"),
    "packed by": ("create package", "creates", "packer"),
    "forwarded by": ("send package", "shipped package", "forwarder"),
    "shipped by": ("send package", "shipped package", "shipper"),
}


@dataclass
class Contesto:
    attributi: dict = field(default_factory=lambda: defaultdict(list))
    legami: dict = field(default_factory=lambda: defaultdict(list))
    autonomi: list = field(default_factory=list)


def carica_contesto(db, piano, fine, *, sql_server):
    schema = "dbo." if sql_server else ""
    contesto = Contesto()
    prima = {}
    per_ruolo = defaultdict(set)
    for indice, (_, evento) in enumerate(piano):
        for oid, _, ruolo in evento.relazioni:
            prima.setdefault(oid, evento)
            per_ruolo[evento.tipo, oid, ruolo].add(indice)

    for origine, destinazione, qualifica in db.execute(
        f"SELECT ocel_source_id, ocel_target_id, ocel_qualifier FROM {schema}[object_object]"
    ):
        if qualifica in ("primarySalesRep", "secondarySalesRep"):
            continue
        tipo, da, a = EVIDENZE[qualifica]
        comuni = per_ruolo[tipo, origine, da] & per_ruolo[tipo, destinazione, a]
        if comuni:
            evento = piano[min(comuni)][1]
            contesto.legami[evento.id].append((origine, destinazione, qualifica))

    tempo = "ocel_time"
    if sql_server:
        tempo = ("CONVERT(varchar(19), CAST(ocel_time AS datetime2(0)), 126)"
                 " + DATENAME(TZOFFSET, ocel_time)")
    for tabella, campi in (
        ("orders", ("price",)), ("items", ("price", "weight")),
        ("packages", ("weight",)), ("products", ("price", "weight")),
        ("employees", ("role",)),
    ):
        query = f"""
            SELECT ocel_id, {tempo}, ocel_changed_field, {', '.join(campi)}
            FROM {schema}[object_{tabella}] WHERE ocel_changed_field IS NOT NULL
        """
        for oid, data, campo, *valori in db.execute(query):
            istante = utc(data)
            if oid not in prima or istante >= fine:
                continue
            valore = valori[campi.index(campo)]
            numero = None if campo == "role" else format(Decimal(str(valore)), ".4f")
            riga = (oid, data, campo, numero, valore if campo == "role" else None)
            evento = prima[oid]
            if istante <= evento.storico:
                contesto.attributi[evento.id].append(riga)
            else:
                contesto.autonomi.append((istante, riga))
    contesto.autonomi.sort()
    return contesto
