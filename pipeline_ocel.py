"""Esegue e riconcilia la pipeline ibrida sul log OCEL, con ripartenza da SQLite."""

import argparse
import hashlib
import json
import os
import sqlite3
import time
from contextlib import closing, contextmanager
from pathlib import Path

from benchmark_ocel import REGISTRO_SQL, SCHEMA, SCRIVI_STATO_SQL, movimenti_eccezioni, p95_ns, valori_stato
from replay_ocel import NS, Evento, Motore, RIFERIMENTO_SQL, carica, iso, numero_positivo, pianifica, utc


SCHEMA_PIPELINE = """
CREATE TABLE configurazione (valore TEXT NOT NULL);
CREATE TABLE ingresso (
    posizione INTEGER PRIMARY KEY,
    evento TEXT NOT NULL UNIQUE,
    tipo TEXT NOT NULL,
    storico TEXT NOT NULL,
    oggetto TEXT,
    articoli TEXT NOT NULL,
    emissione_ns INTEGER NOT NULL,
    ricezione_ns INTEGER NOT NULL
);
CREATE TABLE avanzamento (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    elaborata INTEGER NOT NULL,
    pubblicata INTEGER NOT NULL,
    chiusura_ns INTEGER
);
INSERT INTO avanzamento VALUES (1, 0, 0, NULL);
CREATE TABLE stato_in_attesa (ordine TEXT PRIMARY KEY, valori TEXT NOT NULL);
CREATE TABLE completamenti (
    ordine TEXT PRIMARY KEY,
    posizione INTEGER NOT NULL,
    visibilita_ns INTEGER
);
"""

# Le query di riferimento operano sul prefisso acquisito senza leggere le
# transizioni del motore. I legami diventano disponibili agli eventi che li creano.
SCHEMA_RIFERIMENTO = """
CREATE TABLE archivio (
    posizione INTEGER PRIMARY KEY, evento TEXT, tipo TEXT, storico TEXT,
    oggetto TEXT, articoli TEXT
);
CREATE TABLE taglio (posizione INTEGER NOT NULL);
INSERT INTO taglio VALUES (0);
CREATE VIEW visibili AS
    SELECT * FROM archivio WHERE posizione <= (SELECT posizione FROM taglio);
CREATE VIEW object_object AS
    SELECT DISTINCT v.oggetto AS ocel_source_id, a.value AS ocel_target_id,
           CASE v.tipo WHEN 'place order' THEN 'comprises' ELSE 'contains' END AS ocel_qualifier
    FROM visibili v, json_each(v.articoli) a
    WHERE v.tipo IN ('place order', 'create package');
CREATE VIEW event_object AS
    SELECT evento AS ocel_event_id, oggetto AS ocel_object_id, 'shipped package' AS ocel_qualifier
    FROM visibili WHERE tipo IN ('failed delivery', 'package delivered');
CREATE VIEW event_packagedelivered AS
    SELECT evento AS ocel_id, storico AS ocel_time FROM visibili WHERE tipo = 'package delivered';
CREATE VIEW event_faileddelivery AS
    SELECT evento AS ocel_id, storico AS ocel_time FROM visibili WHERE tipo = 'failed delivery';
"""

STATO_SQL = "SELECT ordine, previsti, consegnati, colli, prima, completa, tentativi, eccezioni FROM stato_ordine"
ARCHIVIO_SQL = "SELECT posizione, evento, tipo, storico, oggetto, articoli FROM ingresso"


@contextmanager
def scrittore_esclusivo(database):
    # Il lock del sistema operativo viene rilasciato anche se il processo termina.
    with database.with_suffix(database.suffix + ".lock").open("a+b") as file:
        file.seek(0)
        try:
            if os.name == "nt":
                import msvcrt

                msvcrt.locking(file.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl

                fcntl.flock(file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as errore:
            raise RuntimeError(f"Impossibile acquisire il lock dello scrittore: {database}") from errore
        yield


def sola_lettura(database):
    return sqlite3.connect(database.resolve().as_uri() + "?mode=ro", uri=True, timeout=30)


def modo_journal():
    # Riferimento sulle versioni con il fix WAL: https://www.sqlite.org/wal.html#the_wal_reset_bug
    versione = sqlite3.sqlite_version_info
    if versione >= (3, 51, 3) or (3, 50, 7) <= versione < (3, 51, 0) or (3, 44, 6) <= versione < (3, 45, 0):
        return "wal"
    return "delete"


def configura(db, configurazione):
    esistente = db.execute("SELECT 1 FROM sqlite_schema WHERE name = 'configurazione'").fetchone()
    if esistente:
        salvata, = db.execute("SELECT valore FROM configurazione").fetchone()
        if json.loads(salvata) != configurazione:
            raise ValueError("La configurazione del database operativo differisce da quella richiesta.")
        return

    if db.execute("SELECT 1 FROM sqlite_schema WHERE name NOT LIKE 'sqlite_%'").fetchone():
        raise ValueError("Il database operativo contiene già uno schema estraneo alla pipeline.")
    with db:
        # Un'unica transazione rende riavviabile anche l'inizializzazione.
        db.executescript("BEGIN IMMEDIATE;\n" + SCHEMA + SCHEMA_PIPELINE)
        db.execute("INSERT INTO configurazione VALUES (?)", (json.dumps(configurazione),))


def decodifica(riga):
    posizione, id_evento, tipo, storico, oggetto, articoli, emissione_ns, ricevuto_ns = riga
    evento = Evento(id_evento, tipo, utc(storico), tuple(json.loads(articoli)), oggetto)
    return posizione, evento, emissione_ns, ricevuto_ns


class Pipeline:
    def __init__(self, db, finestra_ns):
        self.db = db
        self.finestra_ns = finestra_ns
        self.elaborata, self.chiusura = db.execute(
            "SELECT elaborata, chiusura_ns FROM avanzamento"
        ).fetchone()
        self.motore = Motore()
        self.eccezioni_attive = set()
        for riga in db.execute("SELECT * FROM ingresso WHERE posizione <= ? ORDER BY posizione", (self.elaborata,)):
            _, evento, emissione, _ = decodifica(riga)
            self.calcola(evento, emissione)

    def calcola(self, evento, emissione):
        cambi = self.motore.applica(evento, emissione)
        registro = tuple(movimenti_eccezioni(cambi, self.eccezioni_attive))
        return cambi, registro

    def acquisisci(self, posizione, evento, emissione, ricezione):
        contenuto = (posizione, evento.id, evento.tipo, iso(evento.storico),
                     evento.oggetto, json.dumps(sorted(evento.articoli)), emissione)
        with self.db:
            scrittura = self.db.execute(
                "INSERT INTO ingresso VALUES (?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT(evento) DO NOTHING",
                (*contenuto, ricezione),
            )
            if scrittura.rowcount == 0:
                salvata = self.db.execute("SELECT * FROM ingresso WHERE evento = ?", (evento.id,)).fetchone()
                if salvata[:-1] != contenuto:
                    raise ValueError(f"Contenuto discordante per l'evento {evento.id}.")

    def avanza(self, posizione, chiusura):
        self.db.execute("UPDATE avanzamento SET elaborata = ?, chiusura_ns = ? WHERE id = 1",
                        (posizione, chiusura))

    def salva_esito(self, posizione, istante, cambi, registro):
        chiusura = self.chiusura
        if cambi and chiusura is None:
            chiusura = (istante // self.finestra_ns + 1) * self.finestra_ns
        with self.db:
            self.db.executemany("""
                INSERT INTO stato_in_attesa VALUES (?, ?)
                ON CONFLICT(ordine) DO UPDATE SET valori = excluded.valori
            """, ((c.ordine, json.dumps(valori_stato(c.stato.valori_riferimento()))) for c in cambi))
            self.db.executemany("INSERT INTO registro_eccezioni VALUES (?, ?, ?, ?, ?, ?)",
                                ((*r, istante) for r in registro))
            self.db.executemany("INSERT INTO completamenti VALUES (?, ?, NULL)", (
                (c.ordine, posizione) for c in cambi if "ordine_completo" in c.indicatori
            ))
            self.avanza(posizione, chiusura)
        self.elaborata, self.chiusura = posizione, chiusura

    def pubblica(self):
        if self.chiusura is None:
            return
        with self.db:
            pendenti = self.db.execute("SELECT ordine, valori FROM stato_in_attesa").fetchall()
            self.db.executemany(SCRIVI_STATO_SQL, (
                (ordine, *json.loads(valori), self.chiusura) for ordine, valori in pendenti
            ))
            self.db.execute("UPDATE completamenti SET visibilita_ns = ? WHERE visibilita_ns IS NULL",
                            (self.chiusura,))
            self.db.execute("DELETE FROM stato_in_attesa")
            self.db.execute("UPDATE avanzamento SET pubblicata = elaborata, chiusura_ns = NULL WHERE id = 1")
        self.chiusura = None

    def applica_disponibili(self, istante):
        if self.chiusura is not None and self.chiusura <= istante:
            self.pubblica()
        while True:
            riga = self.db.execute("SELECT * FROM ingresso WHERE posizione = ?", (self.elaborata + 1,)).fetchone()
            if riga is None:
                return
            posizione, evento, emissione, _ = decodifica(riga)
            cambi, registro = self.calcola(evento, emissione)
            self.salva_esito(posizione, istante, cambi, registro)


def leggi_taglio(operativo):
    with closing(sola_lettura(operativo)) as db:
        db.execute("BEGIN")
        elaborata, pubblicata = db.execute("SELECT elaborata, pubblicata FROM avanzamento").fetchone()
        archivio = db.execute(ARCHIVIO_SQL + " WHERE posizione <= ?", (elaborata,)).fetchall()
        registro = set(db.execute("SELECT evento, ordine, collo, movimento FROM registro_eccezioni"))
        stati = {r[0]: r[1:] for r in db.execute(STATO_SQL)}
        in_attesa, = db.execute("SELECT COUNT(*) FROM stato_in_attesa").fetchone()
        ingressi, = db.execute("SELECT COUNT(*) FROM ingresso").fetchone()
    return elaborata, pubblicata, archivio, registro, stati, in_attesa, ingressi


def normalizza_stati(righe):
    return {
        ordine: (attesi, consegnati, colli, iso(utc(prima)), iso(utc(completa)), tentativi, eccezioni)
        for ordine, attesi, consegnati, colli, prima, completa, tentativi, eccezioni in righe
    }


def riconcilia(operativo):
    elaborata, pubblicata, archivio, registro, stati, in_attesa, ingressi = leggi_taglio(operativo)
    with closing(sqlite3.connect(":memory:")) as db:
        db.executescript(SCHEMA_RIFERIMENTO)
        db.executemany("INSERT INTO archivio VALUES (?, ?, ?, ?, ?, ?)", archivio)
        db.execute("UPDATE taglio SET posizione = ?", (elaborata,))
        if set(db.execute(REGISTRO_SQL)) != registro:
            raise ValueError(f"Registro divergente dal batch SQL al taglio {elaborata}.")
        db.execute("UPDATE taglio SET posizione = ?", (pubblicata,))
        if normalizza_stati(db.execute(RIFERIMENTO_SQL)) != stati:
            raise ValueError(f"Stati divergenti dal batch SQL al taglio {pubblicata}.")
    return {
        "acquisiti": ingressi, "elaborati": elaborata, "taglio_stati": pubblicata,
        "stati_verificati": len(stati), "movimenti_verificati": len(registro),
        "eventi_in_attesa_di_sequenza": ingressi - elaborata, "ordini_in_attesa_di_pubblicazione": in_attesa,
    }


def verifica_finale(operativo, sorgente, riferimento, totale):
    verifica = riconcilia(operativo)
    if not verifica["acquisiti"] == verifica["elaborati"] == totale or verifica["ordini_in_attesa_di_pubblicazione"]:
        raise ValueError("La pipeline non ha completato l'elaborazione o la pubblicazione.")
    with closing(sola_lettura(sorgente)) as fonte, closing(sola_lettura(operativo)) as db:
        if {r[0]: r[1:] for r in db.execute(STATO_SQL)} != {k: valori_stato(v) for k, v in riferimento.items()}:
            raise ValueError("Stati finali divergenti dal riferimento SQL sul database OCEL originale.")
        if set(fonte.execute(REGISTRO_SQL)) != set(db.execute(
            "SELECT evento, ordine, collo, movimento FROM registro_eccezioni"
        )):
            raise ValueError("Registro finale divergente dal riferimento SQL sul database OCEL originale.")
        movimenti = list(db.execute("""
            SELECT r.movimento, r.visibilita_ns - i.emissione_ns, r.visibilita_ns - i.ricezione_ns
            FROM registro_eccezioni r JOIN ingresso i ON i.evento = r.evento
        """))
        completamenti = list(db.execute("""
            SELECT c.visibilita_ns - i.emissione_ns, c.visibilita_ns - i.ricezione_ns
            FROM completamenti c JOIN ingresso i ON i.posizione = c.posizione
        """))
        if len(completamenti) != sum(v[4] is not None for v in riferimento.values()):
            raise ValueError("Conteggio dei completamenti pubblicati difforme dal riferimento.")
    aperture = [(a, b) for tipo, a, b in movimenti if tipo == "apertura"]
    chiusure = [(a, b) for tipo, a, b in movimenti if tipo == "chiusura"]
    for nome, ritardi in (("apertura", aperture), ("chiusura", chiusure), ("completamento", completamenti)):
        verifica[f"{nome}_p95_da_emissione_secondi_virtuali"] = p95_ns([emissione for emissione, _ in ritardi])
        verifica[f"{nome}_p95_da_ingresso_secondi_virtuali"] = p95_ns([ingresso for _, ingresso in ritardi])
    return verifica


def avvia(args):
    sorgente, operativo = args.database.resolve(), args.operativo.resolve()
    if sorgente == operativo or (operativo.exists() and sorgente.samefile(operativo)):
        raise ValueError("La sorgente e il database operativo devono essere distinti.")
    finestra = round(args.finestra_secondi * NS)
    if finestra < 1:
        raise ValueError("La finestra minima è di un nanosecondo.")
    with args.database.open("rb") as file:
        impronta = hashlib.file_digest(file, "sha256").hexdigest()
    eventi, riferimento = carica(args.database)
    piano = pianifica(eventi, args.fattore)
    istanti = {e.id: istante for istante, e in piano}
    ritardo_id, dopo_id = args.ritarda_evento or (None, None)
    if ritardo_id is not None and (
        ritardo_id not in istanti or dopo_id not in istanti or istanti[dopo_id] <= istanti[ritardo_id]
    ):
        raise ValueError("Specificare un evento da ritardare e un secondo evento storicamente successivo.")
    ritardato = istanti[dopo_id] + 1 if dopo_id else None
    arrivi = sorted(
        (ritardato if e.id == ritardo_id else istante, posizione, e, istante)
        for posizione, (istante, e) in enumerate(piano, 1)
    )
    if (arrivi[-1][0] // finestra + 1) * finestra >= 2**63:
        raise ValueError("L'orizzonte e la finestra eccedono l'intervallo temporale di SQLite.")
    configurazione = {"sorgente_sha256": impronta, "fattore": args.fattore,
                      "finestra_ns": finestra, "ritarda_evento": args.ritarda_evento}
    inizio = time.perf_counter()
    journal = modo_journal()
    with scrittore_esclusivo(operativo), closing(
        sqlite3.connect(operativo, isolation_level="IMMEDIATE", timeout=30)
    ) as db:
        db.execute("PRAGMA synchronous = FULL")
        configura(db, configurazione)
        if db.execute(f"PRAGMA journal_mode = {journal}").fetchone()[0] != journal:
            raise RuntimeError(f"SQLite non ha attivato il journal {journal}.")
        pipeline = Pipeline(db, finestra)
        gia_acquisiti = {posizione: istante for posizione, istante in db.execute(
            "SELECT posizione, ricezione_ns FROM ingresso"
        )}
        pipeline.applica_disponibili(max(gia_acquisiti.values(), default=0))
        for istante, posizione, evento, emissione in arrivi:
            if posizione not in gia_acquisiti:
                pipeline.acquisisci(posizione, evento, emissione, istante)
                pipeline.applica_disponibili(istante)
        pipeline.pubblica()
        verifica = verifica_finale(args.operativo, args.database, riferimento, len(eventi))
    return {**verifica, "clock": "virtuale", "journal": journal, "versione_sqlite": sqlite3.sqlite_version,
            "fattore": args.fattore, "finestra_secondi": finestra / NS,
            "ritarda_evento": args.ritarda_evento, "secondi_esecuzione": time.perf_counter() - inizio}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--operativo", type=Path, required=True, help="Database operativo da creare o riprendere.")
    parser.add_argument("--database", type=Path, default=Path("data/order-management.sqlite"))
    parser.add_argument("--fattore", type=numero_positivo, default=60.0)
    parser.add_argument("--finestra-secondi", type=numero_positivo, default=60.0)
    parser.add_argument("--ritarda-evento", nargs=2, metavar=("EVENTO", "DOPO"),
                        help="Consegna il primo evento dopo il secondo, mantenendo la sequenza logica del replay.")
    parser.add_argument("--riconcilia", action="store_true", help="Verifica in sola lettura i tagli già pubblicati.")
    args = parser.parse_args()
    try:
        risultato = riconcilia(args.operativo) if args.riconcilia else avvia(args)
    except (OSError, sqlite3.Error, ValueError, RuntimeError, OverflowError) as errore:
        parser.exit(1, f"{errore}\n")
    print(json.dumps(risultato, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
