"""Proiezioni operative del RAW confermato, per esecuzione e per episodio."""

import re

from . import SQL
from .motore import CONSEGNA, FALLIMENTO


CONSEGNE = "EXEC ops.sp_GestisciEccezioneConsegna @run_id = ?"
SCORTE = "EXEC ops.sp_GestisciIndisponibilitaArticolo @run_id = ?"


def prepara(db):
    # GO è un separatore di batch di SSMS. ODBC richiede istruzioni separate.
    presenti = db.execute("""
        SELECT OBJECT_ID(N'ops.sp_GestisciEccezioneConsegna', N'P'),
               OBJECT_ID(N'ops.sp_GestisciIndisponibilitaArticolo', N'P'),
               OBJECT_ID(N'ops.eccezioni_consegna', N'U'),
               OBJECT_ID(N'ops.indisponibilita_articoli', N'U')
    """).fetchone()
    if all(presenti):
        return
    script = (SQL / "ops/crea_ops.sql").read_text(encoding="utf-8")
    for batch in re.split(r"(?im)^GO[ \t]*$", script):
        if batch.strip():
            db.execute(batch)


def ricostruisci(db, run_id):
    db.execute(CONSEGNE, run_id)
    db.execute(SCORTE, run_id)


def aggiorna(db, run_id, messaggio):
    tipo = messaggio.get("tipo")
    if tipo in (FALLIMENTO, CONSEGNA):
        db.execute(CONSEGNE + ", @event_id = ?", run_id, messaggio["evento"])
        if tipo == FALLIMENTO:
            return True
        return db.execute("""
            SELECT 1 FROM ops.eccezioni_consegna WHERE run_id = ? AND evento_chiusura = ?
        """, run_id, messaggio["evento"]).fetchone() is not None
    if tipo in ("item out of stock", "reorder item", "pick item"):
        db.execute(SCORTE + ", @event_id = ?", run_id, messaggio["evento"])
        return db.execute("""
            SELECT 1 FROM ops.indisponibilita_articoli
            WHERE run_id = ? AND ? IN (evento_apertura, evento_riordino, evento_chiusura)
        """, run_id, messaggio["evento"]).fetchone() is not None
    return False


def eventi_pubblicati(db, run_id):
    # I fallimenti ripetuti incrementano il contatore senza riaprire l'episodio.
    eventi = {r[0] for r in db.execute("""
        SELECT event_id FROM raw.eventi WHERE run_id = ? AND event_type = 'failed delivery'
    """, run_id)}
    for riga in db.execute("""
        SELECT evento_apertura, evento_riordino, evento_chiusura
        FROM ops.indisponibilita_articoli WHERE run_id = ?
    """, run_id):
        eventi.update(e for e in riga if e is not None)
    return eventi


def verifica(db, run_id, piano):
    """Confronta anche gli episodi aperti nel precaricamento con il log sorgente."""
    consegne, scorte = {}, {}
    aperti = {}
    for _, evento in piano:
        if evento.tipo in (FALLIMENTO, CONSEGNA):
            collo = evento.oggetto
            if evento.tipo == FALLIMENTO:
                apertura = aperti.setdefault(collo, evento.id)
                episodio = consegne.setdefault((collo, apertura), [0, None])
                episodio[0] += 1
            elif collo in aperti:
                consegne[collo, aperti.pop(collo)][1] = evento.id
        elif evento.tipo in ("item out of stock", "reorder item", "pick item"):
            for articolo, _, ruolo in evento.relazioni:
                if ruolo != "item":
                    continue
                if evento.tipo == "item out of stock":
                    apertura = aperti.setdefault(articolo, evento.id)
                    scorte.setdefault((articolo, apertura), [None, None])
                elif articolo in aperti:
                    episodio = scorte[articolo, aperti[articolo]]
                    if evento.tipo == "pick item":
                        episodio[1] = evento.id
                        del aperti[articolo]
                    elif episodio[0] is None:
                        episodio[0] = evento.id
    registrate = {(collo, apertura): [tentativi, chiusura] for collo, apertura, tentativi, chiusura
                  in db.execute("""
                      SELECT package_id, evento_apertura, numero_tentativi, evento_chiusura
                      FROM ops.eccezioni_consegna WHERE run_id = ?
                  """, run_id)}
    articoli = {(item, apertura): [riordino, chiusura] for item, apertura, riordino, chiusura
                in db.execute("""
                    SELECT item_id, evento_apertura, evento_riordino, evento_chiusura
                    FROM ops.indisponibilita_articoli WHERE run_id = ?
                """, run_id)}
    if registrate != consegne or articoli != scorte:
        raise ValueError(f"Gli episodi OPS del run {run_id} divergono dal log.")
    print(f"[OPS] Verificati {len(consegne)} episodi di consegna e {len(scorte)} indisponibilità.")
