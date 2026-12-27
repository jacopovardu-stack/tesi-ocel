"""Campagna sul periodo scelto. Senza --avvia mostra solo il piano e lo spazio stimato."""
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
def piano(nome, repliche, inizio=replay.INIZIO_DEMO, fine=replay.FINE_DEMO, finestre=False):
    parser = replay.parametri()
    for replica in range(1, repliche + 1):
        if finestre:
            # W isola la frequenza senza raffiche, coda o trasporto artificiale.
            for minuti in ((15, 30, 60) if replica % 2 else (60, 30, 15)):
                args = parser.parse_args(["--raw", "--replica", str(replica), "--seme", str(41 + replica),
                                          "--finestra-minuti", str(minuti)])
                args.inizio, args.fine = inizio, fine
                args.campagna, args.scenario = nome, "W"
                yield args
            continue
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
                args.inizio, args.fine = inizio, fine
                args.campagna, args.scenario = nome, lettera
                yield args


def anteprima(db, numero, eventi_per_prova):
    # Stima per il periodo scelto sulla base delle pagine usate, indici compresi.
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
        print(f"Stima RAW aggiuntivo: {float(raw)*eventi_per_prova*numero/eventi:.1f} MiB "
              "(esclusi replay, OPS e log).")
    for percorso, spazio in db.execute("""
        SELECT DISTINCT v.volume_mount_point, v.available_bytes/1073741824.0
        FROM sys.database_files f CROSS APPLY sys.dm_os_volume_stats(DB_ID(), f.file_id) v
    """):
        print(f"Spazio libero su {percorso} {spazio:.1f} GiB")


# Una prova interrotta va rifatta. Mescolare versioni del codice renderebbe ambiguo il confronto.
def completate(db, op):
    if not db.execute("SELECT COL_LENGTH('replay.configurazioni','campagna')").fetchone()[0]:
        return {}
    prove = {}
    impronta = replay.versione_codice()[1]
    for replica, modo, scenario, run, stato, versione, minuti, stesso_periodo in db.execute("""
        SELECT c.replica,b.modalita_temporale,c.scenario,c.run_id,r.stato,c.impronta_sha256,
               c.finestra_minuti, CASE WHEN r.inizio_log_utc=? AND r.fine_log_utc=? THEN 1 ELSE 0 END
        FROM replay.configurazioni c JOIN replay.profili_broker b ON b.run_id=c.run_id
        JOIN replay.esecuzioni_distribuite r ON r.run_id=c.run_id WHERE c.campagna=?
    """, op.inizio.isoformat(), op.fine.isoformat(), op.nome):
        if not stesso_periodo or (scenario == "W") != op.confronta_finestre:
            raise ValueError("Nome già usato per un altro periodo o piano. Cambiare --nome.")
        if stato == "in_corso":
            raise ValueError(f"Replay {run} ancora in corso. Controllare prima di riprendere.")
        if stato == "completata":
            if versione != impronta:
                raise ValueError("Codice modificato. Usare un altro nome di campagna.")
            chiave = (replica, modo, minuti, scenario)
            if chiave in prove:
                raise ValueError(f"Prove duplicate per {chiave}. Verificare la campagna.")
            prove[chiave] = run
    return prove


def confronta(db, nome, repliche):
    # Una sola misura per evento, anche quando il collo riguarda più ordini.
    righe = db.execute("""
        SELECT DISTINCT c.replica, x.evento, c.finestra_minuti,
               m.invio_a_pubblicazione_ms - e.invio_a_pubblicazione_ms
        FROM replay.configurazioni c
        JOIN replay.esecuzioni_distribuite r ON r.run_id=c.run_id
        JOIN replay.registro_eccezioni x ON x.run_id=c.run_id
        LEFT JOIN replay.latenze_replay e ON e.run_id=x.run_id AND e.posizione=x.posizione AND e.percorso='event-driven'
        LEFT JOIN replay.latenze_replay m ON m.run_id=e.run_id AND m.posizione=e.posizione AND m.evento=e.evento
            AND m.percorso='micro-batch'
        WHERE c.campagna=? AND c.scenario='W' AND c.replica<=? AND r.stato='completata'
        ORDER BY c.replica, x.evento
    """, nome, repliche)
    misure = {}
    for replica, evento, minuti, anticipo in righe:
        misure.setdefault((replica, evento), {})[minuti] = anticipo
    if not misure:
        print("Nessuna apertura o chiusura nel periodo.")
        return
    print("Anticipo OPS sul lotto in ms | positivo se OPS arriva prima")
    print("Replica | evento | 15 min | 30 min | 60 min")
    for (replica, evento), valori in misure.items():
        if any(valori.get(m) is None for m in (15, 30, 60)):
            raise ValueError(f"Misure incomplete per {evento}, replica {replica}.")
        print(f"{replica} | {evento} | {valori[15]:.2f} | {valori[30]:.2f} | {valori[60]:.2f}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--nome", default="demo01")
    parser.add_argument("--repliche", type=int, default=5)
    parser.add_argument("--inizio", type=replay.data_utc, default=replay.INIZIO_DEMO)
    parser.add_argument("--fine", type=replay.data_utc, default=replay.FINE_DEMO)
    parser.add_argument("--confronta-finestre", action="store_true", help="Solo 15, 30 e 60 minuti senza ritardi artificiali.")
    parser.add_argument("--avvia", action="store_true", help="Esegue le prove mancanti.")
    op = parser.parse_args()
    if not op.nome.strip() or len(op.nome) > 64 or op.repliche < 1:
        parser.error("Usare un nome da 1 a 64 caratteri e almeno una replica.")
    prove = list(piano(op.nome, op.repliche, op.inizio, op.fine, op.confronta_finestre))
    replay.configura(prove[0])
    tipo = "finestre 15/30/60 min" if op.confronta_finestre else "scenari A-F | stress e proporzionale"
    print(f"{op.nome} | {len(prove)} prove | {tipo} | {op.inizio} - {op.fine}", flush=True)
    with closing(replay.apri_archivio()) as db:
        fatte = completate(db, op)
        mancanti = [a for a in prove if (a.replica, a.modalita_temporale, a.finestra_minuti, a.scenario) not in fatte]
        minuti = (op.fine - op.inizio).total_seconds() / prove[0].accelerazione / 60
        print(f"Da eseguire: {len(mancanti)} | {len(mancanti)*minuti:g} minuti nominali oltre a caricamenti e verifiche")
        if mancanti:
            eventi, _ = replay.prepara_replay(False)
            if not any(t >= 0 for t, _ in eventi):
                raise ValueError("Nessun evento nel periodo selezionato.")
            # I lotti brevi possono non contenere abbastanza eventi per E e F.
            for a in mancanti:
                if a.confronta_raffica:
                    replay.valida_raffiche(a, eventi)
            if not op.avvia:
                anteprima(db, len(mancanti), len(eventi))
        if not op.avvia:
            return
    for i, args in enumerate(mancanti, 1):
        chiave = (args.replica, args.modalita_temporale, args.finestra_minuti)
        print(f"\n[{i}/{len(mancanti)}] {args.scenario} | {args.finestra_minuti} min | {args.modalita_temporale} | seme {args.seme}", flush=True)
        replay.configura(args)
        riferimento = fatte[(*chiave, "D")] if args.confronta_raffica else None
        run = replay.avvia(args, riferimento_raffica=riferimento)
        fatte[(*chiave, args.scenario)] = run
    if op.confronta_finestre:
        with closing(replay.apri_archivio()) as db:
            confronta(db, op.nome, op.repliche)
    print(f"Campagna {op.nome} completata.")


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        raise SystemExit("Interrotta. Ripetere il comando per riprendere.")
    except (ValueError, RuntimeError, OSError, replay.pyodbc.Error) as errore:
        raise SystemExit(f"Campagna interrotta: {errore}")
