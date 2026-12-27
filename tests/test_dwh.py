"""Collaudo logico in memoria sul dataset v3, senza scritture su SQL Server."""

import json
import sqlite3
import unittest
from contextlib import closing

from importa_ocel import controlla_sorgente
from ocel import DATASET, SQL
from ocel.broker import Broker, MICRO_BATCH
from ocel.motore import leggi_eventi, Motore, normalizza_stati


# Usa la stessa CTE eseguita da Hop, inclusi i filtri sul taglio e sul run.
caricamento = (SQL / "dwh/carica_ordini.sql").read_text(encoding="utf-8")
STATO = caricamento.split("-- BEGIN stato_finestra")[1].split("-- END stato_finestra")[0]


class LetturaSQLite:
    """Adatta soltanto la sintassi di lettura degli orari ISO del file originale."""

    def __init__(self, src):
        self.src = src

    def execute(self, query):
        if "SWITCHOFFSET" in query:
            query = "SELECT ocel_id, ocel_time FROM " + query.split(" FROM ")[-1]
        return self.src.execute(query.replace("dbo.", ""))


def riferimento_batch(fine):
    """Esegue sul file v3 le CTE del consuntivo, senza le scritture T-SQL."""
    sql = (SQL / "batch/calcola_consuntivo.sql").read_text(encoding="utf-8")
    query = sql[sql.index("WITH ordini AS"):sql.index("INSERT INTO batch.consuntivo_ordini")]
    query = query.replace("OCEL_SOURCE.dbo.", "") + """
        SELECT o.ordine, o.inserimento_utc, a.previsti, a.consegnati,
               COALESCE(c.colli,0), a.prima_consegna, a.consegna_completa,
               COALESCE(c.tentativi_falliti,0), COALESCE(c.eccezioni_aperte,0)
        FROM ordini o LEFT JOIN consegne_ordini a ON a.ordine=o.ordine
        LEFT JOIN esiti_colli c ON c.ordine=o.ordine
    """
    with closing(sqlite3.connect(DATASET.as_uri() + "?mode=ro", uri=True)) as src:
        return list(src.execute(query, {"fino_a_utc": fine}))


class TestFact(unittest.TestCase):
    def test_consuntivo_completo(self):
        righe = riferimento_batch(None)
        self.assertEqual(len(righe), 2000)
        self.assertEqual(len({r[0] for r in righe}), 2000)

    def test_demo(self):
        with closing(sqlite3.connect(DATASET.as_uri() + "?mode=ro", uri=True)) as src:
            controlla_sorgente(src)
            eventi = leggi_eventi(LetturaSQLite(src))
        with closing(sqlite3.connect(":memory:")) as db, Broker() as broker:
            db.executescript((SQL / "verifiche/verifica_replay.sqlite.sql").read_text(encoding="utf-8"))
            db.executescript("""
                ATTACH ':memory:' AS raw;
                ATTACH ':memory:' AS replay;
                CREATE TABLE raw.eventi(run_id,event_id,event_type,event_time);
                CREATE TABLE raw.eventi_oggetti(run_id,event_id,object_id,qualifier);
                CREATE INDEX raw.legami ON eventi_oggetti(run_id,event_id,qualifier);
                CREATE TABLE replay.esecuzioni_distribuite(run_id,stato,fine_log_utc);
                CREATE TABLE replay.configurazioni(run_id,usa_raw);
                CREATE TABLE replay.stato_micro_batch(run_id,chiusura_ns,ordine,previsti,
                    consegnati,colli,prima,completa,tentativi,eccezioni);
                CREATE TABLE [#taglio](chiusura_ns,fine_log_utc);
                INSERT INTO [#taglio] VALUES(0,'');
                CREATE TABLE [#attesi](run_id,ordine,cliente,taglio,inserimento,conferma,
                    pagamento,prima,completa,previsti,consegnati,colli,tentativi,eccezioni,
                    PRIMARY KEY(run_id,ordine));
                INSERT INTO replay.esecuzioni_distribuite VALUES
                    (1,'completata','2024-02-20T17:00:00+00:00');
                INSERT INTO replay.configurazioni VALUES(1,1);
            """)
            motore = Motore()
            i = posizione = 0
            conteggi = []
            snapshot = {}
            for ora in (15, 16, 17):
                fine = f"2024-02-20T{ora}:00:00+00:00"
                inizio = i
                while i < len(eventi) and eventi[i].storico.isoformat() < fine:
                    i += 1
                conteggi.append(i - inizio)
                broker.aggiungi([{"indice": j} for j in range(inizio, i)] + [{"chiusura_ns": ora-15}])
                lotto = broker.leggi(MICRO_BATCH, posizione)
                posizione = lotto[-1]["posizione"]
                stati = {}
                for msg in lotto[:-1]:
                    e = eventi[msg["indice"]]
                    storico = e.storico.isoformat()
                    db.execute("INSERT INTO archivio VALUES (?,?,?,?,?,?)",
                               (msg["indice"]+1,e.id,e.tipo,storico,e.oggetto,json.dumps(e.articoli)))
                    db.execute("INSERT INTO raw.eventi VALUES(1,?,?,?)", (e.id,e.tipo,storico))
                    db.executemany("INSERT INTO raw.eventi_oggetti VALUES(1,?,?,?)",
                                   ((e.id,obj,ruolo) for obj,_,ruolo in e.relazioni))
                    for cambio in motore.applica(e):
                        stati[cambio.ordine] = cambio.stato.valori_sql()
                db.executemany("INSERT INTO replay.stato_micro_batch VALUES(1,?,?,?,?,?,?,?,?,?)",
                               ((ora-15,ordine,*stato) for ordine,stato in stati.items()))
                db.execute("UPDATE taglio SET posizione=?", (i,))
                db.execute("UPDATE [#taglio] SET chiusura_ns=?,fine_log_utc=?", (ora-15,fine))
                db.execute("DELETE FROM [#attesi]")
                db.execute(STATO, {"run": 1})
                self.assertEqual(normalizza_stati(db.execute("SELECT * FROM stati_attesi")),
                                 normalizza_stati(db.execute("""SELECT ordine,previsti,consegnati,
                                     colli,prima,completa,tentativi,eccezioni FROM [#attesi]""")))
                snapshot[ora] = set(db.execute("SELECT * FROM [#attesi]"))
                if ora > 15:
                    righe = set(db.execute("""SELECT ordine,inserimento,previsti,consegnati,
                        colli,prima,completa,tentativi,eccezioni FROM [#attesi]"""))
                    self.assertEqual(len(righe), 1807)
                    self.assertCountEqual(righe, riferimento_batch(fine))
            self.assertEqual(conteggi, [18789,13,7])
            db.execute("UPDATE taglio SET posizione=?", (i,))
            attesi = normalizza_stati(db.execute("SELECT * FROM stati_attesi"))
            fact = normalizza_stati(db.execute("""SELECT ordine,previsti,consegnati,colli,
                prima,completa,tentativi,eccezioni FROM [#attesi]"""))
            self.assertEqual(len(fact), 1807)
            self.assertEqual(fact, attesi)
            self.assertEqual(db.execute("""SELECT count(*) FROM [#attesi] WHERE cliente IS NULL
                OR inserimento>=taglio OR conferma>=taglio OR pagamento>=taglio""").fetchone()[0], 0)
            self.assertEqual((1807, 1730, 39, 38), db.execute("""SELECT count(*),
                sum(previsti=consegnati),sum(consegnati=0),sum(consegnati BETWEEN 1 AND previsti-1)
                FROM [#attesi]""").fetchone())
            db.execute("DELETE FROM [#attesi]")
            # Ricostruzione delle 16 dopo avere acquisito anche la seconda finestra.
            db.execute("UPDATE [#taglio] SET chiusura_ns=1,fine_log_utc='2024-02-20T16:00:00+00:00'")
            db.execute(STATO, {"run": 1})
            self.assertEqual(set(db.execute("SELECT * FROM [#attesi]")), snapshot[16])
            db.execute("DELETE FROM [#attesi]")
            db.execute("UPDATE replay.esecuzioni_distribuite SET stato='in_corso'")
            db.execute(STATO, {"run": 1})
            self.assertEqual(db.execute("SELECT COUNT(*) FROM [#attesi]").fetchone()[0], 0)


if __name__ == "__main__":
    unittest.main()
