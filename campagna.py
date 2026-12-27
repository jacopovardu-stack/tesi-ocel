"""Campagna sulla demo di due ore. Senza --avvia legge solo lo spazio occupato."""
import argparse
from contextlib import closing

import replay_distribuito as replay

# Lettera, trasporto, servizio FIFO, eventi per raffica, periodicità.
SCENARI = (
    ("A", "baseline", False, 0, 0),
    ("B", "degradato", False, 0, 0),
    ("C", "critico", False, 0, 0),
    ("D", "degradato", True, 0, 0),
    ("E", "degradato", True, 10, 0),
    ("F", "degradato", True, 5, 1),
)


# La stessa replica usa lo stesso seme in tutti gli scenari per confrontare D con E e F a parità di estrazioni.
def piano(nome, repliche):
    parser = replay.parametri()
    for replica in range(1, repliche + 1):
        # Alternare le modalità per ridurre l'effetto dell'ordine di esecuzione.
        modi = ("stress", "proporzionale")
        for modo in modi if replica % 2 else reversed(modi):
            for lettera, profilo, fifo, eventi, ogni in SCENARI:
                opzioni = ["--raw", "--replica", str(replica), "--seme", str(41 + replica),
                           "--modalita-temporale", modo, "--trasporto", profilo]
                if fifo:
                    opzioni.extend(["--servizio-ms", "350", "850"])
                if eventi:
                    opzioni.extend(["--confronta-raffica", "--eventi-raffica", str(eventi),
                                    "--ogni-finestre", str(ogni)])
                args = parser.parse_args(opzioni)
                args.campagna, args.scenario = nome, lettera
                yield args


def anteprima(db, numero):
    # Stima per la demo sulla base delle pagine usate, indici compresi.
    # Lo spazio libero interno ai file dati è distinto da quello sul volume.
    raw, altri, eventi, libero = db.execute("""
        SELECT SUM(CASE WHEN s.name='raw' THEN p.used_page_count ELSE 0 END)/128.0,
               SUM(CASE WHEN s.name IN ('replay','ops') THEN p.used_page_count ELSE 0 END)/128.0,
               SUM(CASE WHEN s.name='raw' AND t.name='eventi' AND p.index_id IN (0,1)
                        THEN p.row_count ELSE 0 END),
               (SELECT SUM(CONVERT(bigint,size)-FILEPROPERTY(name,'SpaceUsed'))/128.0
                FROM sys.database_files WHERE type=0)
        FROM sys.dm_db_partition_stats p JOIN sys.tables t ON t.object_id=p.object_id
        JOIN sys.schemas s ON s.schema_id=t.schema_id
    """).fetchone()
    print(f"RAW {raw:.1f} MiB | replay e OPS {altri:.1f} MiB | liberi nei file dati {libero:.1f} MiB")
    if eventi:
        print(f"Stima RAW aggiuntivo: {float(raw)*18809*numero/eventi:.1f} MiB "
              "(esclusi replay, OPS e log).")
    for percorso, spazio in db.execute("""
        SELECT DISTINCT v.volume_mount_point, v.available_bytes/1073741824.0
        FROM sys.database_files f CROSS APPLY sys.dm_os_volume_stats(DB_ID(), f.file_id) v
    """):
        print(f"Spazio libero su {percorso} {spazio:.1f} GiB")


# Una prova interrotta va rifatta. Mescolare versioni del codice renderebbe ambiguo il confronto.
def completate(db, nome):
    if not db.execute("SELECT COL_LENGTH('replay.configurazioni','campagna')").fetchone()[0]:
        return {}
    prove = {}
    impronta = replay.versione_codice()[1]
    for replica, modo, scenario, run, stato, versione in db.execute("""
        SELECT c.replica,b.modalita_temporale,c.scenario,c.run_id,r.stato,c.impronta_sha256
        FROM replay.configurazioni c JOIN replay.profili_broker b ON b.run_id=c.run_id
        JOIN replay.esecuzioni_distribuite r ON r.run_id=c.run_id WHERE c.campagna=?
    """, nome):
        if stato == "in_corso":
            raise ValueError(f"Replay {run} ancora in corso. Controllare prima di riprendere.")
        if stato == "completata":
            if versione != impronta:
                raise ValueError("Codice modificato. Usare un altro nome di campagna.")
            prove[replica, modo, scenario] = run
    return prove


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--nome", default="demo01")
    parser.add_argument("--repliche", type=int, default=5)
    parser.add_argument("--avvia", action="store_true", help="Esegue le prove mancanti.")
    op = parser.parse_args()
    if not op.nome.strip() or len(op.nome) > 64 or op.repliche < 1:
        parser.error("Usare un nome da 1 a 64 caratteri e almeno una replica.")
    prove = list(piano(op.nome, op.repliche))
    print(f"{op.nome} | {len(prove)} prove | scenari A-F | stress e proporzionale", flush=True)
    with closing(replay.apri_archivio()) as db:
        fatte = completate(db, op.nome)
        mancanti = [a for a in prove if (a.replica, a.modalita_temporale, a.scenario) not in fatte]
        print(f"Da eseguire: {len(mancanti)} | {len(mancanti)} minuti nominali oltre a caricamenti e verifiche")
        if not op.avvia:
            anteprima(db, len(mancanti))
            return
    for i, args in enumerate(mancanti, 1):
        chiave = (args.replica, args.modalita_temporale)
        print(f"\n[{i}/{len(mancanti)}] {args.scenario} | {args.modalita_temporale} | seme {args.seme}", flush=True)
        replay.configura(args)
        riferimento = fatte[(*chiave, "D")] if args.confronta_raffica else None
        run = replay.avvia(args, riferimento_raffica=riferimento)
        fatte[(*chiave, args.scenario)] = run
    print(f"Campagna {op.nome} completata.")


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        raise SystemExit("Interrotta. Ripetere il comando per riprendere.")
    except (ValueError, RuntimeError, OSError, replay.pyodbc.Error) as errore:
        raise SystemExit(f"Campagna interrotta: {errore}")
