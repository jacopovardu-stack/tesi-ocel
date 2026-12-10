"""Mostra dal vivo il replay dell'ordine o-990018 sul log OCEL originale."""

import argparse
import sqlite3
import time
from contextlib import closing
from pathlib import Path

from benchmark_ocel import REGISTRO_SQL, prepara_eventi, pubblicazioni, valori_stato
from replay_ocel import NS, avvia_event_driven, carica, pianifica


ORDINE = "o-990018"
PRIMA_CONSEGNA = "deliver_p-660012"
FALLIMENTO = "fail_p-660026_5"
CONSEGNA_FINALE = "deliver_p-660026"
MODI = {"micro-batch": "Micro-batch", "ibrido": "Ibrido"}
FATTORE_REPLAY = 60
FINESTRA_NS = 60 * NS
VELOCITA_SCHERMO = 4


def risultati_demo(database):
    eventi, riferimento = carica(database)
    piano = pianifica(eventi, FATTORE_REPLAY)
    righe, _, _ = avvia_event_driven(piano, False)
    lotti_evento = list(prepara_eventi(righe, con_registro=True))
    attesi = {ordine: valori_stato(stato) for ordine, stato in riferimento.items()}
    with closing(sqlite3.connect(database.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        registro_atteso = set(db.execute(REGISTRO_SQL))
    eventi_demo = {
        evento.id: (emissione, evento) for emissione, evento in piano
        if evento.id in (PRIMA_CONSEGNA, FALLIMENTO, CONSEGNA_FINALE)
    }
    if len(eventi_demo) != 3 or ORDINE not in attesi:
        raise ValueError(f"Il caso {ORDINE} non è presente nel dataset.")

    stati_visibili = {}
    registro_visibile = {}
    for modo in MODI:
        finali = {}
        registro = set()
        for lotto in pubblicazioni(lotti_evento, modo, FINESTRA_NS, fase_ns=0):
            for chiave, *stato in lotto.stati:
                finali[chiave] = tuple(stato)
                if chiave == ORDINE:
                    previsti, consegnati, _, prima, completa, _, _ = stato
                    fotografia = (lotto.istante_ns, consegnati, previsti)
                    if prima:
                        stati_visibili.setdefault((modo, PRIMA_CONSEGNA), fotografia)
                    if completa:
                        stati_visibili.setdefault((modo, CONSEGNA_FINALE), fotografia)
            for evento, ordine, collo, azione, _ in lotto.registro:
                registro.add((evento, ordine, collo, azione))
                if ordine == ORDINE and evento in (FALLIMENTO, CONSEGNA_FINALE):
                    registro_visibile[modo, evento] = (lotto.istante_ns, azione)
        if finali != attesi or registro != registro_atteso:
            raise ValueError(f"{MODI[modo]} diverge dal riferimento SQL.")
    return eventi_demo, stati_visibili, registro_visibile, len(eventi), len(attesi), len(registro_atteso)


def scene_demo(eventi, stati, registro):
    descrizioni = {
        PRIMA_CONSEGNA: "Consegna del primo collo",
        FALLIMENTO: "Tentativo di consegna fallito",
        CONSEGNA_FINALE: "Consegna del secondo collo",
    }
    for evento in (PRIMA_CONSEGNA, FALLIMENTO, CONSEGNA_FINALE):
        emissione, dato = eventi[evento]
        righe = []
        for modo, nome in MODI.items():
            if (modo, evento) in registro:
                istante, azione = registro[modo, evento]
                messaggio = {"apertura": "Eccezione aperta", "chiusura": "Eccezione chiusa"}[azione]
                righe.append((istante - emissione, nome, messaggio))
        if evento != FALLIMENTO:
            micro_batch = stati["micro-batch", evento]
            ibrido = stati["ibrido", evento]
            if micro_batch != ibrido:
                raise ValueError("Lo stato dell’ordine diverge tra le modalità a parità di finestra.")
            istante, consegnati, previsti = ibrido
            stato = "Ordine completo" if consegnati == previsti else "Ordine parziale"
            righe.append((istante - emissione, "Entrambi", f"{stato}, {consegnati} articoli su {previsti}"))
        yield dato, descrizioni[evento], sorted(righe)


def proietta(scene, passo_passo, senza_attese):
    mesi = ("gen", "feb", "mar", "apr", "mag", "giu", "lug", "ago", "set", "ott", "nov", "dic")
    for indice, (evento, descrizione, righe) in enumerate(scene):
        if passo_passo and not senza_attese:
            input("\nPremi Invio per emettere l’evento successivo. ")
        elif indice and not senza_attese:
            time.sleep(1.4)
        storico = evento.storico
        print(f"\n{storico.day:02d} {mesi[storico.month - 1]} {storico.year}   {descrizione} {evento.oggetto}", flush=True)
        trascorso = 0
        for ritardo, modo, messaggio in righe:
            if not senza_attese:
                time.sleep((ritardo - trascorso) / NS / VELOCITA_SCHERMO)
            tempo = f"{ritardo / NS:.2f}".replace(".", ",")
            print(f"  +{tempo:>5} s   {modo:<11}   {messaggio}", flush=True)
            trascorso = ritardo


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", type=Path, default=Path(__file__).resolve().parent / "data/order-management.sqlite")
    parser.add_argument("--passo-passo", action="store_true", help="Attendi Invio prima di ogni evento della dimostrazione.")
    parser.add_argument("--senza-attese", action="store_true", help="Stampa i risultati senza le pause a schermo.")
    args = parser.parse_args()
    print(f"DEMO REPLAY OCEL   Ordine {ORDINE}\nLettura del log SQLite e confronto delle modalità…", flush=True)
    try:
        eventi, stati, registro, totale, ordini, movimenti = risultati_demo(args.database)
        scene = list(scene_demo(eventi, stati, registro))
        print(f"Replay a {FATTORE_REPLAY}×, finestra di {FINESTRA_NS // NS} s. I tempi indicati sono virtuali.", flush=True)
        print(f"Proiezione a schermo {VELOCITA_SCHERMO}× più rapida, con i giorni intermedi saltati.", flush=True)
        proietta(scene, args.passo_passo, args.senza_attese)
    except (OSError, sqlite3.Error, ValueError, KeyError) as errore:
        parser.exit(1, f"{errore}\n")
    n_eventi, n_ordini, n_movimenti = (f"{n:,}".replace(",", ".") for n in (totale, ordini, movimenti))
    print(f"\nRiprodotti {n_eventi} eventi. Verifica SQL riuscita su {n_ordini} stati e {n_movimenti} movimenti.",
          flush=True)


if __name__ == "__main__":
    main()
