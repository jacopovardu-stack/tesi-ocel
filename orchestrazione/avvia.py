"""Avvio locale del replay e del caricamento Hop, con Prefect opzionale."""
import argparse
from pathlib import Path
import subprocess
import sys
from contextlib import closing

# Lo script si trova fuori dal motore di replay per mantenerne invariata l'impronta.
ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
import replay_distribuito as replay


def nuovo_replay():
    args = replay.parametri().parse_args(["--raw"])
    replay.configura(args)
    return replay.avvia(args)


def carica(run_id, hop):
    # Il workflow verifica autonomamente stato, RAW e coerenza con il consuntivo.
    comando = [hop, "-j", "tesi-ocel", "-e", "DEV", "-r", "local",
               "-f", str(ROOT / "hop/carica_ordini.hwf"), "-p", f"RUN_ID={run_id}"]
    risultato = subprocess.run(comando, cwd=ROOT, stdout=subprocess.PIPE,
                               stderr=subprocess.STDOUT, text=True, errors="replace")
    print(risultato.stdout)
    risultato.check_returncode()
    # I dati di una precedente esecuzione non bastano a provare il successo attuale.
    if f"Replay {run_id} completato" not in risultato.stdout or " - ERROR:" in risultato.stdout:
        raise RuntimeError("Hop non ha confermato il caricamento.")
    with closing(replay.apri_archivio()) as db:
        ordini = db.execute("SELECT COUNT(*) FROM dwh.FactOrdini WHERE run_id=?", run_id).fetchone()[0]
    if not ordini:
        raise RuntimeError("Nessun ordine pubblicato.")
    return ordini


def esegui(run_id, hop, avvia, pubblica):
    if not Path(hop).is_file():
        raise FileNotFoundError(hop)
    if run_id is None:
        run_id = avvia()
    print(f"Caricamento Hop del replay {run_id}", flush=True)
    ordini = pubblica(run_id, hop)
    print(f"Replay {run_id} | {ordini} ordini pubblicati")
    return run_id


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-id", type=int, help="Riusa un replay senza ripeterlo.")
    parser.add_argument("--hop", default=r"C:\Apache\hop\hop-run.bat")
    parser.add_argument("--prefect", action="store_true")
    op = parser.parse_args()
    if op.run_id is not None and not 0 < op.run_id < 10**18:
        parser.error("ID da 1 a 18 cifre positive.")
    if not op.prefect:
        return esegui(op.run_id, op.hop, nuovo_replay, carica)

    from prefect import flow, task

    # Nessun tentativo automatico per non duplicare le prove sperimentali.
    @flow(name="Logistica OCEL", retries=0, log_prints=True)
    def logistica(run_id, hop):
        return esegui(run_id, hop, task(nuovo_replay, retries=0), task(carica, retries=0))

    return logistica(op.run_id, op.hop)


if __name__ == "__main__":
    main()
