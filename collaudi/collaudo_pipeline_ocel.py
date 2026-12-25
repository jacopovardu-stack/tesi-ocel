"""Collaudo ripetibile del replay ibrido, con arresti e batch concorrente."""

import argparse
import json
import os
import subprocess
import sys
import time
from contextlib import closing
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory

from collaudi import pipeline_ocel as pipeline
from replay_ocel import NS, carica


CREAZIONE = "create_p-660026"
FALLIMENTO = "fail_p-660026_5"
CONSEGNA = "deliver_p-660026"


def aspetta(percorso, processo=None, timeout=60):
    scadenza = time.monotonic() + timeout
    while not percorso.exists():
        if processo is not None and processo.poll() is not None:
            raise RuntimeError(f"Processo terminato prima di {percorso.name}: {processo.returncode}")
        if time.monotonic() >= scadenza:
            raise TimeoutError(f"Attesa scaduta: {percorso.name}")
        time.sleep(0.05)


def opzioni(database, operativo, perturbato):
    return argparse.Namespace(database=database, operativo=operativo, fattore=60.0,
                              finestra_secondi=60.0, ritarda_evento=[CREAZIONE, CONSEGNA] if perturbato else None)


def processo_figlio(database, operativo, posizione, fase):
    segnali = operativo.parent

    class PipelineCollaudo(pipeline.Pipeline):
        def avanza(self, posizione_corrente, chiusura):
            super().avanza(posizione_corrente, chiusura)
            if fase == "prima" and posizione_corrente == posizione:
                os._exit(37)

        def salva_esito(self, posizione_corrente, istante, cambi, registro):
            super().salva_esito(posizione_corrente, istante, cambi, registro)
            if fase == "dopo" and posizione_corrente == posizione:
                riga = self.db.execute("SELECT * FROM ingresso WHERE posizione = ?", (posizione,)).fetchone()
                _, evento, emissione, ricezione = pipeline.decodifica(riga)
                self.acquisisci(posizione, evento, emissione, ricezione + 1)
                try:
                    self.acquisisci(posizione, replace(evento, tipo="diverso"), emissione, ricezione + 2)
                except ValueError:
                    (segnali / "conflitto-rifiutato").touch()
                else:
                    raise AssertionError("Accettato un evento già acquisito con contenuto diverso.")
                os._exit(38)
            if fase == "concorrenza" and posizione_corrente == posizione + 5:
                (segnali / "lettura-pronta").touch()
                aspetta(segnali / "lettura-aperta")
            if fase == "concorrenza" and posizione_corrente == posizione + 15:
                (segnali / "scrittura-avanzata").touch()
                aspetta(segnali / "lettura-finita")

    pipeline.Pipeline = PipelineCollaudo
    print(json.dumps(pipeline.avvia(opzioni(database, operativo, True))))


def avvia_figlio(database, operativo, posizione, fase):
    return [sys.executable, "-m", "collaudi.collaudo_pipeline_ocel", "figlio", str(database), str(operativo),
            str(posizione), fase]


def posizione_corrente(db):
    return db.execute("SELECT elaborata FROM avanzamento").fetchone()[0]


def collauda(database, cartella):
    if pipeline.modo_journal() != "wal":
        raise RuntimeError("Il collaudo con lettura concorrente richiede SQLite 3.51.3 o un backport del fix WAL.")
    eventi, _ = carica(database)
    posizione = next(i for i, evento in enumerate(eventi, 1) if evento.id == FALLIMENTO)
    prima_della_coda = next(i for i, evento in enumerate(eventi, 1) if evento.id == CREAZIONE)
    ordinato = pipeline.avvia(opzioni(database, cartella / "ordinato.sqlite", False))
    assert ordinato["stati_verificati"] == 2_000 and ordinato["movimenti_verificati"] == 1_570
    assert ordinato["apertura_p95_da_emissione_secondi_virtuali"] == 0
    assert ordinato["completamento_p95_da_emissione_secondi_virtuali"] == 57.05
    print("Replay ordinato e confronto con il benchmark verificati.", flush=True)

    operativo = cartella / "perturbato.sqlite"
    arresti = {}
    for fase, codice, offset in (("prima", 37, -1), ("dopo", 38, 0)):
        esito = subprocess.run(avvia_figlio(database, operativo, posizione, fase), check=False)
        assert esito.returncode == codice, (fase, esito.returncode)
        taglio = pipeline.riconcilia(operativo)
        assert taglio["elaborati"] == posizione + offset
        assert taglio["ordini_in_attesa_di_pubblicazione"] > 0
        assert taglio["eventi_in_attesa_di_sequenza"] > 0
        with closing(pipeline.sola_lettura(operativo)) as db:
            movimenti = db.execute("SELECT COUNT(*) FROM registro_eccezioni WHERE evento = ?", (FALLIMENTO,)).fetchone()[0]
            assert (movimenti == 0) == (fase == "prima")
            assert db.execute("SELECT COUNT(*) FROM ingresso WHERE evento = ?", (FALLIMENTO,)).fetchone() == (1,)
        arresti[fase] = {**taglio, "movimenti_del_fallimento": movimenti}
        punto = "prima del commit" if fase == "prima" else "dopo il commit"
        print(f"Ripartenza {punto} verificata al taglio {taglio['elaborati']}.", flush=True)
    assert (cartella / "conflitto-rifiutato").exists()

    with subprocess.Popen(avvia_figlio(database, operativo, posizione, "concorrenza"),
                          stdout=subprocess.PIPE, text=True, encoding="utf-8") as scrittore:
        try:
            aspetta(cartella / "lettura-pronta", scrittore)
            with closing(pipeline.sola_lettura(operativo)) as lettore:
                lettore.execute("BEGIN")
                taglio_lettore = posizione_corrente(lettore)
                (cartella / "lettura-aperta").touch()
                aspetta(cartella / "scrittura-avanzata", scrittore)
                assert posizione_corrente(lettore) == taglio_lettore == posizione + 5
                batch = pipeline.riconcilia(operativo)
                assert batch["elaborati"] == posizione + 15
            (cartella / "lettura-finita").touch()
            risposta, _ = scrittore.communicate(timeout=120)
            assert scrittore.returncode == 0, scrittore.returncode
        finally:
            if scrittore.poll() is None:
                scrittore.terminate()
    perturbato = json.loads(risposta)
    assert perturbato["stati_verificati"] == 2_000 and perturbato["movimenti_verificati"] == 1_570
    assert perturbato["eventi_in_attesa_di_sequenza"] == 0
    with closing(pipeline.sola_lettura(operativo)) as db:
        ritardo_apertura, = db.execute("""
            SELECT r.visibilita_ns - i.ricezione_ns
            FROM registro_eccezioni r JOIN ingresso i ON i.evento = r.evento
            WHERE r.evento = ? AND r.ordine = 'o-990018'
        """, (FALLIMENTO,)).fetchone()
        assert ritardo_apertura > 0
        assert db.execute("PRAGMA integrity_check").fetchone() == ("ok",)
    return {
        "ordinato": ordinato, "perturbato": perturbato, "arresti": arresti,
        "batch_concorrente": {"taglio_lettore_persistente": taglio_lettore, **batch},
        "sequenza": {"posizione_creazione_ritardata": prima_della_coda, "posizione_fallimento": posizione,
                     "attesa_apertura_dall_ingresso_secondi_virtuali": ritardo_apertura / NS,
                     "duplicato_identico_ignorato": True, "duplicato_contenuto_diverso_rifiutato": True},
    }


def main():
    if len(sys.argv) > 1 and sys.argv[1] == "figlio":
        _, _, database, operativo, posizione, fase = sys.argv
        processo_figlio(Path(database), Path(operativo), int(posizione), fase)
        return
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", type=Path, default=Path("data/order-management.sqlite"))
    parser.add_argument("--output", type=Path, required=True, help="Nuovo JSON per i risultati del collaudo.")
    args = parser.parse_args()
    if args.output.exists() or not args.output.parent.is_dir():
        parser.error("specificare un nuovo file di output in una directory esistente")
    with TemporaryDirectory(prefix="collaudo-pipeline-ocel-") as temp:
        risultati = collauda(args.database.resolve(), Path(temp))
    with args.output.open("x", encoding="utf-8") as file:
        json.dump(risultati, file, ensure_ascii=False, indent=2)
        file.write("\n")
    print(f"Collaudo completato: {args.output.resolve()}")


if __name__ == "__main__":
    main()
