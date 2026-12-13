"""Affianca le scritture event-driven e micro-batch del replay in due tabelle SQLite."""

import argparse
import sqlite3
import time
from collections import Counter, defaultdict, deque
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

from demo_replay_flusso import VELOCITA_SCHERMO_FLUSSO, interfaccia_flusso
from demo_replay_ocel import (
    CONSEGNA_FINALE, FALLIMENTO, FATTORE_REPLAY, FINESTRA_NS, ORDINE,
    PRIMA_CONSEGNA, VELOCITA_SCHERMO,
)
from replay_ocel import NS, avvia_event_driven, avvia_micro_batch, carica, numero_positivo, pianifica, verifica


RADICE = Path(__file__).resolve().parent
TABELLE = {"event-driven": "stato_event_driven", "micro-batch": "stato_micro_batch"}
CASI = {
    ORDINE: (PRIMA_CONSEGNA, FALLIMENTO, CONSEGNA_FINALE),
    "o-991728": ("deliver_p-660983", "fail_p-660995_273", "deliver_p-660995"),
}
DESCRIZIONI = ("Primo collo consegnato", "Tentativo di consegna fallito", "Secondo collo consegnato")
SCELTE = {"Finestre diverse  •  o-990018": ORDINE, "Stessa finestra  •  o-991728": "o-991728"}
SCHEMA = """
    id_evento TEXT NOT NULL,
    id_ordine TEXT NOT NULL,
    id_collo TEXT NOT NULL,
    storico_utc TEXT NOT NULL,
    emissione_replay_s REAL NOT NULL,
    visibilita_replay_s REAL NOT NULL,
    emissione_clock_ns INTEGER NOT NULL,
    visibilita_clock_ns INTEGER NOT NULL,
    ritardo_replay_s REAL NOT NULL CHECK (ritardo_replay_s >= 0),
    scrittura_utc TEXT NOT NULL,
    articoli_consegnati INTEGER NOT NULL,
    articoli_attesi INTEGER NOT NULL,
    colli_in_eccezione INTEGER NOT NULL,
    PRIMARY KEY (id_evento, id_ordine)
"""


def orologio(istante_ns):
    secondo_centesimi = 100
    ns_per_centesimo = NS // secondo_centesimi
    centesimi_totali = (istante_ns + ns_per_centesimo // 2) // ns_per_centesimo
    secondi, centesimi = divmod(centesimi_totali, secondo_centesimi)
    ore, secondi = divmod(secondi, 3600)
    minuti, secondi = divmod(secondi, 60)
    return f"{ore:02d}:{minuti:02d}:{secondi:02d},{centesimi:02d}"


def prepara(database, ordine=ORDINE):
    eventi, riferimento = carica(database)
    piano = pianifica(eventi, FATTORE_REPLAY)
    risultati = {
        "event-driven": avvia_event_driven(piano, reale=False),
        "micro-batch": avvia_micro_batch(piano, FINESTRA_NS, reale=False),
    }
    verifica(riferimento, risultati)
    descrizioni = dict(zip(CASI[ordine], DESCRIZIONI))
    emissioni = [r for r in risultati["event-driven"][0]
                 if r.transizione.ordine == ordine and r.transizione.evento.id in descrizioni]
    if len(emissioni) != len(descrizioni):
        raise ValueError(f"Pubblicazioni incomplete per l’ordine {ordine}.")
    chiusure = defaultdict(list)
    for riga in risultati["micro-batch"][0]:
        if riga.pubblicata and riga.transizione.ordine == ordine:
            chiusure[riga.pubblicazione_ns].append(riga)
    ingressi = Counter(emissione_ns // FINESTRA_NS for emissione_ns, _ in piano)
    confini = set()
    cronologia = []
    for riga in emissioni:
        istante = riga.transizione.emissione_ns
        indice = istante // FINESTRA_NS
        confini.update((indice, indice + 1))
        cronologia.append((istante, "evento", (descrizioni[riga.transizione.evento.id], riga)))
    for indice in sorted(confini):
        istante = indice * FINESTRA_NS
        cronologia.append((istante, "batch", (ingressi[indice - 1], chiusure[istante])))
    # Una finestra [inizio, fine) si chiude prima di elaborare gli eventi sul confine.
    cronologia.sort(key=lambda azione: azione[:2])
    azioni = []
    precedente = cronologia[0][0]
    for istante, tipo, dato in cronologia:
        delta = istante - precedente
        attesa_ms = min(5_500, round(delta / NS / VELOCITA_SCHERMO * 1_000))
        if delta > FINESTRA_NS:
            attesa_ms = 1_300
        azioni.append((attesa_ms, istante, tipo, dato))
        precedente = istante
    origine = emissioni[0].transizione.emissione_ns
    return origine, azioni, len(eventi), len(riferimento)


def crea_database(percorso):
    # Riserva un file nuovo, anche se due finestre vengono avviate insieme.
    percorso.touch(exist_ok=False)
    with closing(sqlite3.connect(percorso)) as db:
        db.executescript("BEGIN;\n" + "\n".join(
            f"CREATE TABLE {tabella} ({SCHEMA});" for tabella in TABELLE.values()
        ) + "\nCOMMIT;")


def scrivi(db, tabella, riga, origine):
    cambio = riga.transizione
    evento, stato = cambio.evento, cambio.stato
    with db:
        db.execute(f"INSERT INTO {tabella} VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", (
            evento.id, cambio.ordine, evento.oggetto, evento.storico.isoformat(),
            (cambio.emissione_ns - origine) / NS,
            (riga.pubblicazione_ns - origine) / NS,
            cambio.emissione_ns, riga.pubblicazione_ns,
            (riga.pubblicazione_ns - cambio.emissione_ns) / NS,
            datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
            stato.consegnati, stato.previsti, len(stato.eccezioni),
        ))


def leggi(percorso, tabella):
    with closing(sqlite3.connect(percorso.as_uri() + "?mode=ro", uri=True)) as db:
        return db.execute(f"""
            SELECT storico_utc, articoli_consegnati, articoli_attesi, colli_in_eccezione,
                   visibilita_clock_ns, ritardo_replay_s
            FROM {tabella} ORDER BY visibilita_replay_s, storico_utc
        """).fetchall()


def righe_da_scrivere(tipo, dato):
    if tipo == "evento":
        yield TABELLE["event-driven"], dato[1]
    else:
        for riga in dato[1]:
            yield TABELLE["micro-batch"], riga


def esporta(percorso, origine, azioni):
    crea_database(percorso)
    with closing(sqlite3.connect(percorso)) as db:
        for _, _, tipo, dato in azioni:
            for tabella, riga in righe_da_scrivere(tipo, dato):
                scrivi(db, tabella, riga, origine)


def interfaccia(database, cartella, ordine_iniziale=ORDINE, *, velocita_flusso=VELOCITA_SCHERMO_FLUSSO):
    # L'esportazione e il collaudo SQL possono funzionare anche senza un display.
    import tkinter as tk
    from tkinter import ttk

    sfondo, bianco, inchiostro, tenue = "#F3F7F7", "#FFFFFF", "#142D35", "#49636A"
    accento, bordo = "#146B60", "#D6E4E2"
    titolo = "Segoe UI"

    class Demo:
        def __init__(self):
            self.root = tk.Tk()
            self.root.title("Replay OCEL | Due tabelle SQLite")
            self.root.geometry("1220x690")
            self.root.minsize(990, 585)
            self.root.configure(bg=sfondo)
            self.root.protocol("WM_DELETE_WINDOW", self.chiudi)
            self.db = None
            self.percorso = None
            self.timer = None
            self.in_pausa = False
            self.alberi, self.contatori = {}, {}
            self.caso = tk.StringVar(value=next(k for k, v in SCELTE.items() if v == ordine_iniziale))
            self.evento_corrente = tk.StringVar(value="Premi Avvia replay per far entrare il primo evento.")
            self.tempo = tk.StringVar(value="T replay è il tempo trascorso dal primo evento dell’intero log.")
            self.cadenza = tk.StringVar(value="Micro-batch programmato ogni 60 secondi del replay.")
            self.esito = tk.StringVar(value="Le tabelle saranno create all’avvio e rilette dopo ogni scrittura.")
            self.nome_file = tk.StringVar(value="Il percorso del database comparirà qui.")
            self.costruisci()

        def testo(self, genitore, valore, grandezza, colore, sfondo_locale, *, peso="normal"):
            return tk.Label(genitore, text=valore, font=(titolo, grandezza, peso), fg=colore,
                            bg=sfondo_locale, anchor="w")

        def costruisci(self):
            s = ttk.Style(self.root)
            s.theme_use("clam")
            s.configure("Demo.Treeview", font=(titolo, 10), rowheight=37, borderwidth=0,
                        background=bianco, fieldbackground=bianco, foreground=inchiostro)
            s.configure("Demo.Treeview.Heading", font=(titolo, 10, "bold"), background="#EAF1F1",
                        foreground=inchiostro, relief="flat", padding=(6, 8))
            s.configure("Avvio.TButton", font=(titolo, 11, "bold"), padding=(12, 8),
                        background=accento, foreground=bianco, borderwidth=0)
            s.map("Avvio.TButton", background=[("disabled", "#D8E5E3"), ("active", "#0C554D")],
                  foreground=[("disabled", tenue)])
            s.configure("Azione.TButton", font=(titolo, 10), padding=(10, 7))

            testata = tk.Frame(self.root, bg=inchiostro, padx=26, pady=17)
            testata.pack(fill="x")
            sinistra = tk.Frame(testata, bg=inchiostro)
            sinistra.pack(side="left", fill="x", expand=True)
            self.testo(sinistra, "Replay OCEL", 23, bianco, inchiostro, peso="bold").pack(fill="x")
            self.testo(sinistra, "Due modalità di pubblicazione sullo stesso flusso", 11, "#BFD4D5", inchiostro).pack(fill="x", pady=(4, 0))
            self.avvio = ttk.Button(testata, text="Avvia replay", style="Avvio.TButton", command=self.avvia)
            self.avvio.pack(side="right", padx=(10, 0))
            self.pausa = ttk.Button(testata, text="Pausa", style="Azione.TButton", command=self.cambia_pausa, state="disabled")
            self.pausa.pack(side="right")
            self.selettore = ttk.Combobox(testata, textvariable=self.caso, values=list(SCELTE), state="readonly", width=37)
            self.selettore.pack(side="right", padx=(12, 10))

            corpo = tk.Frame(self.root, bg=sfondo, padx=24, pady=17)
            corpo.pack(fill="both", expand=True)
            evento = tk.Frame(corpo, bg="#E4F0EE", padx=15, pady=10)
            evento.pack(fill="x")
            tk.Label(evento, textvariable=self.evento_corrente, font=(titolo, 12, "bold"), bg="#E4F0EE",
                     fg=inchiostro, anchor="w").pack(fill="x")
            tk.Label(evento, textvariable=self.tempo, font=(titolo, 10), bg="#E4F0EE", fg=tenue,
                     anchor="w").pack(fill="x", pady=(4, 0))

            pannelli = tk.Frame(corpo, bg=sfondo)
            pannelli.pack(fill="both", expand=True, pady=16)
            pannelli.columnconfigure((0, 1), weight=1, uniform="tabelle")
            pannelli.rowconfigure(0, weight=1)
            for colonna, (modo, tabella) in enumerate(TABELLE.items()):
                scheda = tk.Frame(pannelli, bg=bianco, highlightbackground=bordo, highlightthickness=1, padx=13, pady=12)
                scheda.grid(row=0, column=colonna, sticky="nsew", padx=(0, 7) if colonna == 0 else (7, 0))
                etichetta = "Event-driven" if modo == "event-driven" else "Micro-batch"
                self.testo(scheda, etichetta, 17, accento, bianco, peso="bold").pack(fill="x")
                self.testo(scheda, tabella, 10, tenue, bianco).pack(fill="x", pady=(2, 9))
                colonne = ("storico", "articoli", "esito", "visibile", "ritardo")
                albero = ttk.Treeview(scheda, columns=colonne, show="headings", height=4, style="Demo.Treeview")
                intestazioni = ("Log storico UTC", "Articoli", "Stato", "Visibile a T", "Ritardo")
                for nome, etichetta, larghezza in zip(colonne, intestazioni, (113, 48, 101, 96, 59)):
                    albero.heading(nome, text=etichetta, anchor="w")
                    albero.column(nome, width=larghezza, minwidth=larghezza, anchor="w", stretch=True)
                albero.tag_configure("nuova", background="#E6F3EF")
                albero.pack(fill="both", expand=True)
                self.alberi[tabella] = albero
                contatore = self.testo(scheda, "0 righe confermate", 10, tenue, bianco)
                contatore.pack(fill="x", pady=(7, 0))
                self.contatori[tabella] = contatore

            tk.Label(corpo, textvariable=self.cadenza, font=(titolo, 10, "bold"), fg=accento, bg=sfondo,
                     anchor="w").pack(fill="x", pady=(0, 5))
            tk.Label(corpo, textvariable=self.esito, font=(titolo, 10), fg=inchiostro, bg=sfondo,
                     anchor="w").pack(fill="x", pady=(0, 6))
            piede = tk.Frame(corpo, bg=sfondo)
            piede.pack(fill="x")
            ttk.Entry(piede, textvariable=self.nome_file, state="readonly").pack(side="left", fill="x", expand=True)
            ttk.Button(piede, text="Copia percorso", style="Azione.TButton", command=self.copia).pack(side="right", padx=(8, 0))
            ttk.Button(piede, text="Flusso 60 s", style="Azione.TButton", command=self.apri_flusso).pack(side="right", padx=(8, 0))

        def apri_flusso(self):
            interfaccia_flusso(database, cartella, genitore=self.root, velocita_schermo=velocita_flusso)

        def avvia(self):
            try:
                ordine = SCELTE[self.caso.get()]
                self.origine, azioni, self.eventi, self.ordini = prepara(database, ordine)
                cartella.mkdir(parents=True, exist_ok=True)
                self.percorso = cartella / f"replay_{datetime.now():%Y%m%d_%H%M%S}_{uuid4().hex[:6]}.sqlite"
                crea_database(self.percorso)
                self.db = sqlite3.connect(self.percorso)
                self.nome_file.set(str(self.percorso))
                self.azioni = deque(azioni)
                self.ultima_chiusura = None
                self.evento_corrente.set(f"Ordine {ordine} in attesa del primo evento mostrato.")
                self.cadenza.set("Micro-batch programmato ogni 60 secondi del replay.")
                for tabella in self.alberi:
                    self.aggiorna_tabella(tabella)
                self.selettore.configure(state="disabled")
                self.avvio.configure(state="disabled")
                self.pausa.configure(text="Pausa", state="normal")
                self.in_pausa = False
                self.prossima()
            except (OSError, sqlite3.Error, ValueError) as errore:
                self.ferma(str(errore))

        def aggiorna_tabella(self, tabella):
            righe = leggi(self.percorso, tabella)
            albero = self.alberi[tabella]
            albero.delete(*albero.get_children())
            for storico, consegnati, attesi, eccezioni, visibilita, ritardo in righe:
                stato = "Completo" if consegnati == attesi else ("Eccezione aperta" if eccezioni else "Parziale")
                stampato = f"{ritardo:.2f} s".replace(".", ",")
                data_utc = datetime.fromisoformat(storico).strftime("%d/%m/%y %H:%M:%S")
                riga = albero.insert("", "end", values=(data_utc, f"{consegnati}/{attesi}", stato,
                                                       orologio(visibilita), stampato))
            if righe:
                albero.item(riga, tags=("nuova",))
            self.contatori[tabella].configure(text=f"{len(righe)} " + ("riga confermata" if len(righe) == 1 else "righe confermate"))

        def pianifica(self, millisecondi):
            self.scadenza = time.monotonic() + millisecondi / 1_000
            self.timer = self.root.after(millisecondi, self.esegui)

        def prossima(self):
            if self.azioni:
                self.pianifica(self.azioni[0][0])
            else:
                eventi, ordini = (f"{n:,}".replace(",", ".") for n in (self.eventi, self.ordini))
                self.ferma(f"Scritture completate. Riprodotti {eventi} eventi e verificati {ordini} stati finali con SQL.")

        def esegui(self):
            self.timer = None
            _, istante, tipo, dato = self.azioni.popleft()
            try:
                self.tempo.set(f"T replay {orologio(istante)}  •  dal primo evento del log  •  replay a 60×  •  pause compresse")
                if tipo == "evento":
                    descrizione, riga = dato
                    evento = riga.transizione.evento
                    storico = evento.storico.strftime("%d/%m/%Y alle %H:%M:%S UTC")
                    self.evento_corrente.set(f"{descrizione}  •  {storico}  •  collo {evento.oggetto}")
                    prossima = (istante // FINESTRA_NS + 1) * FINESTRA_NS
                    self.esito.set(f"Scrittura event-driven a T {orologio(istante)}. Prossima chiusura a T {orologio(prossima)}.")
                else:
                    ingressi, cambiamenti = dato
                    n = len(cambiamenti)
                    aggiornamenti = "0 righe per l’ordine" if n == 0 else f"{n} " + ("riga per l’ordine" if n == 1 else "righe per l’ordine")
                    saltate = ((istante - self.ultima_chiusura) // FINESTRA_NS - 1
                               if self.ultima_chiusura is not None else 0)
                    self.ultima_chiusura = istante
                    salto = f"  •  {saltate} finestre omesse a schermo" if saltate else ""
                    self.cadenza.set(f"Chiusura a T {orologio(istante)}  •  {ingressi} eventi nel log  •  {aggiornamenti}{salto}")
                    self.esito.set("Il micro-batch consolida l’ultimo stato per ordine nella finestra.")
                for tabella, riga in righe_da_scrivere(tipo, dato):
                    scrivi(self.db, tabella, riga, self.origine)
                    self.aggiorna_tabella(tabella)
                self.prossima()
            except (OSError, sqlite3.Error) as errore:
                self.ferma(str(errore))

        def cambia_pausa(self):
            if self.in_pausa:
                self.in_pausa = False
                self.pausa.configure(text="Pausa")
                self.pianifica(self.attesa_residua)
            elif self.timer is not None:
                self.attesa_residua = max(0, round((self.scadenza - time.monotonic()) * 1_000))
                self.root.after_cancel(self.timer)
                self.timer = None
                self.in_pausa = True
                self.pausa.configure(text="Riprendi")

        def copia(self):
            if self.percorso is not None:
                self.root.clipboard_clear()
                self.root.clipboard_append(str(self.percorso))

        def ferma(self, messaggio):
            if self.db is not None:
                self.db.close()
                self.db = None
            self.esito.set(messaggio)
            self.selettore.configure(state="readonly")
            self.avvio.configure(text="Ricomincia", state="normal")
            self.pausa.configure(text="Pausa", state="disabled")

        def chiudi(self):
            if self.timer is not None:
                self.root.after_cancel(self.timer)
            if self.db is not None:
                self.db.close()
            self.root.destroy()

    Demo().root.mainloop()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", type=Path, default=RADICE / "data/order-management.sqlite")
    parser.add_argument("--cartella-output", type=Path, default=RADICE / "output_demo_sqlite")
    parser.add_argument("--ordine", choices=CASI, default=ORDINE)
    parser.add_argument("--velocita-schermo", type=numero_positivo, default=VELOCITA_SCHERMO_FLUSSO,
                        help="Velocità di visualizzazione del flusso. Il valore 1 usa il clock del replay.")
    modalita = parser.add_mutually_exclusive_group()
    modalita.add_argument("--esporta", type=Path, help="Crea un database di prova senza aprire la finestra.")
    modalita.add_argument("--flusso", action="store_true",
                          help="Apri la demo con avvisi immediati e registro a finestre di 60 secondi.")
    args = parser.parse_args()
    try:
        if args.flusso:
            interfaccia_flusso(args.database, args.cartella_output.resolve(), velocita_schermo=args.velocita_schermo)
        elif args.esporta is None:
            interfaccia(args.database, args.cartella_output.resolve(), args.ordine,
                        velocita_flusso=args.velocita_schermo)
        else:
            origine, azioni, _, _ = prepara(args.database, args.ordine)
            esporta(args.esporta.resolve(), origine, azioni)
            print(f"Database creato in {args.esporta.resolve()}")
    except (OSError, sqlite3.Error, ValueError) as errore:
        parser.exit(1, f"{errore}\n")


if __name__ == "__main__":
    main()
