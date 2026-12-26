"""Mostra gli avvisi logistici immediati e il registro periodico degli eventi OCEL."""

import argparse
import sqlite3
import time
from collections import deque
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path

from replay_distribuito import DURATA_NS, FATTORE_REPLAY, FINESTRA_NS, INIZIO, ora_log
from replay_ocel import CONSEGNA, FALLIMENTO, NS, Motore, carica, numero_positivo


NUMERO_FINESTRE = DURATA_NS // FINESTRA_NS
VELOCITA_SCHERMO_FLUSSO = 1.25
NOME_ARCHIVIO = "replay_flusso.sqlite"
EVENT_DRIVEN = "eventi_event_driven"
MICRO_BATCH = "eventi_micro_batch"
ESAURIMENTO = "item out of stock"
REGOLA_AVVISI = "apertura eccezione di consegna e articolo esaurito"
CONTATORI_VUOTI = {EVENT_DRIVEN: "Nessun avviso registrato", MICRO_BATCH: "0 eventi scritti"}
TIPI = {
    "place order": "Ordine inserito", "confirm order": "Ordine confermato", "pay order": "Pagamento",
    "payment reminder": "Sollecito pagamento", "pick item": "Prelievo articolo", ESAURIMENTO: "Articolo esaurito",
    "reorder item": "Riordino articolo", "create package": "Collo preparato", "send package": "Collo spedito",
    FALLIMENTO: "Consegna fallita", CONSEGNA: "Collo consegnato",
}
COLONNE = """
    run_id INTEGER NOT NULL REFERENCES esecuzioni_replay(run_id),
    id_evento TEXT NOT NULL,
    tipo TEXT NOT NULL,
    storico_utc TEXT NOT NULL,
    emissione_replay_ns INTEGER NOT NULL,
    visibilita_replay_ns INTEGER NOT NULL,
    numero_transazione INTEGER NOT NULL,
    scrittura_utc TEXT NOT NULL,
    PRIMARY KEY (run_id, id_evento)
"""
SCHEMA_ARCHIVIO = f"""
BEGIN IMMEDIATE;
CREATE TABLE IF NOT EXISTS esecuzioni_replay (
    run_id INTEGER PRIMARY KEY,
    stato TEXT NOT NULL CHECK (stato IN ('in_corso', 'completata', 'interrotta', 'errore')),
    iniziata_utc TEXT NOT NULL,
    terminata_utc TEXT,
    inizio_log_utc TEXT NOT NULL,
    fine_log_utc TEXT NOT NULL,
    fattore_replay INTEGER NOT NULL,
    finestra_secondi INTEGER NOT NULL,
    regola_avvisi TEXT NOT NULL,
    velocita_schermo REAL NOT NULL DEFAULT 1.0 CHECK (velocita_schermo > 0)
);
CREATE TABLE IF NOT EXISTS {EVENT_DRIVEN} ({COLONNE});
CREATE TABLE IF NOT EXISTS {MICRO_BATCH} ({COLONNE});
CREATE VIEW IF NOT EXISTS confronto_avvisi AS
SELECT a.run_id, a.id_evento, a.tipo, a.storico_utc,
       a.scrittura_utc AS scrittura_avviso_utc,
       b.scrittura_utc AS scrittura_lotto_utc,
       (b.visibilita_replay_ns - a.visibilita_replay_ns) / 1000000000.0 AS anticipo_replay_s
FROM {EVENT_DRIVEN} a
LEFT JOIN {MICRO_BATCH} b ON b.run_id = a.run_id AND b.id_evento = a.id_evento;
"""


def tratto_log(database):
    eventi, _ = carica(database)
    motore = Motore()
    fine = ora_log(DURATA_NS)
    arrivi, avvisi = [], set()
    for evento in eventi:
        if evento.storico >= fine:
            break
        delta = evento.storico - INIZIO
        microsecondi = (delta.days * 86400 + delta.seconds) * 1_000_000 + delta.microseconds
        istante = microsecondi * 1_000 // FATTORE_REPLAY
        # Ricostruisce anche gli episodi aperti prima del segmento mostrato.
        cambi = motore.applica(evento, istante)
        if istante >= 0:
            arrivi.append((istante, evento))
            if evento.tipo == ESAURIMENTO or any("eccezione_aperta" in cambio.indicatori for cambio in cambi):
                avvisi.add(evento.id)
    return arrivi, avvisi


def ora_utc():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def apri_archivio(percorso):
    percorso.parent.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(percorso)
    try:
        db.execute("PRAGMA foreign_keys = ON")
        with db:
            db.executescript(SCHEMA_ARCHIVIO)
            colonne = {riga[1] for riga in db.execute("PRAGMA table_info(esecuzioni_replay)")}
            if "velocita_schermo" not in colonne:
                db.execute("""
                    ALTER TABLE esecuzioni_replay ADD COLUMN velocita_schermo
                    REAL NOT NULL DEFAULT 1.0 CHECK (velocita_schermo > 0)
                """)
    except sqlite3.Error:
        db.close()
        raise
    return db


class Flusso:
    def __init__(self, percorso, arrivi, avvisi, *, velocita_schermo=1.0):
        self.percorso = percorso
        self.arrivi = deque(arrivi)
        self.avvisi = avvisi
        self.in_attesa = []
        self.prossimo_confine = FINESTRA_NS
        self.transazioni_event_driven = 0
        self.transazioni_batch = 0
        self.ultimo_lotto = None
        self.db = apri_archivio(percorso)
        try:
            with self.db:
                cursore = self.db.execute("""
                    INSERT INTO esecuzioni_replay (
                        stato, iniziata_utc, inizio_log_utc, fine_log_utc,
                        fattore_replay, finestra_secondi, regola_avvisi, velocita_schermo
                    ) VALUES ('in_corso', ?, ?, ?, ?, ?, ?, ?)
                """, (ora_utc(), INIZIO.isoformat(), ora_log(DURATA_NS).isoformat(),
                      FATTORE_REPLAY, FINESTRA_NS // NS, REGOLA_AVVISI, velocita_schermo))
                self.run_id = cursore.lastrowid
        except sqlite3.Error:
            self.db.close()
            raise

    def scrivi(self, tabella, arrivi, visibilita, transazione):
        ora_scrittura = ora_utc()
        with self.db:
            self.db.executemany(f"""
                INSERT INTO {tabella} (
                    run_id, id_evento, tipo, storico_utc, emissione_replay_ns,
                    visibilita_replay_ns, numero_transazione, scrittura_utc
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """, (
                (self.run_id, evento.id, evento.tipo, evento.storico.isoformat(), istante,
                 visibilita, transazione, ora_scrittura)
                for istante, evento in arrivi
            ))

    def avanza(self, tempo):
        aggiornate = set()
        while self.prossimo_confine <= DURATA_NS:
            if self.arrivi and self.arrivi[0][0] < self.prossimo_confine:
                arrivo = self.arrivi[0]
                istante, evento = arrivo
                if istante > tempo:
                    break
                if evento.id in self.avvisi:
                    self.scrivi(EVENT_DRIVEN, [arrivo], istante, self.transazioni_event_driven + 1)
                    self.transazioni_event_driven += 1
                    aggiornate.add(EVENT_DRIVEN)
                self.in_attesa.append(self.arrivi.popleft())
            elif self.prossimo_confine <= tempo:
                quanti = len(self.in_attesa)
                if quanti:
                    self.scrivi(MICRO_BATCH, self.in_attesa, self.prossimo_confine, self.transazioni_batch + 1)
                    self.transazioni_batch += 1
                    self.in_attesa.clear()
                    aggiornate.add(MICRO_BATCH)
                self.ultimo_lotto = (self.prossimo_confine, quanti)
                self.prossimo_confine += FINESTRA_NS
            else:
                break
        return aggiornate

    def leggi(self, tabella):
        with closing(sqlite3.connect(self.percorso.as_uri() + "?mode=ro", uri=True)) as db:
            return db.execute(f"""
                SELECT storico_utc, tipo, id_evento, visibilita_replay_ns, numero_transazione, scrittura_utc
                FROM {tabella}
                WHERE run_id = ?
                ORDER BY visibilita_replay_ns DESC, rowid DESC
            """, (self.run_id,)).fetchall()

    def chiudi(self, stato):
        try:
            with self.db:
                self.db.execute("""
                    UPDATE esecuzioni_replay SET stato = ?, terminata_utc = ? WHERE run_id = ?
                """, (stato, ora_utc(), self.run_id))
        finally:
            self.db.close()


def interfaccia_flusso(database, cartella, *, velocita_schermo=VELOCITA_SCHERMO_FLUSSO):
    import tkinter as tk
    from tkinter import ttk

    percorso = cartella.resolve() / NOME_ARCHIVIO
    secondi_finestra = FINESTRA_NS // NS
    durata_a_schermo = f"{secondi_finestra / velocita_schermo:g}".replace(".", ",")
    sfondo, bianco, inchiostro, tenue = "#F3F7F7", "#FFFFFF", "#142D35", "#49636A"
    accento, allarme, bordo = "#146B60", "#A03F22", "#D6E4E2"
    font = "Segoe UI"

    class Riproduzione:
        def __init__(self):
            self.root = tk.Tk()
            self.root.title("Replay OCEL | Avvisi e micro-batch")
            self.root.geometry("1220x710")
            self.root.minsize(1000, 620)
            self.root.configure(bg=sfondo)
            self.root.protocol("WM_DELETE_WINDOW", self.root.destroy)
            self.root.bind("<Destroy>", self.alla_chiusura)
            self.flusso = None
            self.timer = None
            self.in_pausa = False
            self.tempo = 0
            self.tempo_base = 0
            self.alberi, self.contatori = {}, {}
            self.orario = tk.StringVar(value="15:00:00 UTC")
            self.chiusura = tk.StringVar(value="16:00:00 UTC")
            self.attesa = tk.StringVar(value="0")
            self.finestra = tk.StringVar(value=f"Finestra 1/{NUMERO_FINESTRE} · 00 / {secondi_finestra} s di replay")
            self.ultimo_lotto = tk.StringVar(value="In attesa della prima scadenza.")
            self.percorso = tk.StringVar(value=str(percorso))
            self.esecuzione = tk.StringVar(value="Esecuzione –")
            self.costruisci()

        def label(self, genitore, testo, dimensione, colore, sfondo_locale, *, grassetto=False):
            return tk.Label(genitore, text=testo, font=(font, dimensione, "bold" if grassetto else "normal"),
                            fg=colore, bg=sfondo_locale, anchor="w")

        def costruisci(self):
            stile = ttk.Style(self.root)
            stile.theme_use("clam")
            stile.configure("Flusso.Treeview", font=(font, 10), rowheight=32, background=bianco,
                            fieldbackground=bianco, foreground=inchiostro)
            stile.configure("Flusso.Treeview.Heading", font=(font, 10, "bold"), background="#EAF1F1", padding=(6, 8))
            stile.configure("Flusso.TButton", font=(font, 10, "bold"), padding=(12, 8), background=accento, foreground=bianco)
            stile.map("Flusso.TButton", background=[("disabled", "#D8E5E3"), ("active", "#0C554D")],
                       foreground=[("disabled", tenue)])
            stile.configure("Flusso.Horizontal.TProgressbar", background=accento, troughcolor="#D9E7E5")

            testata = tk.Frame(self.root, bg=inchiostro, padx=24, pady=15)
            testata.pack(fill="x")
            titoli = tk.Frame(testata, bg=inchiostro)
            titoli.pack(side="left", fill="x", expand=True)
            self.label(titoli, "Replay ibrido OCEL", 23, bianco, inchiostro, grassetto=True).pack(fill="x")
            self.label(titoli, f"20 febbraio 2024 · Un’ora del log in {durata_a_schermo} s a schermo", 11,
                       "#BFD4D5", inchiostro).pack(fill="x")
            self.avvio = ttk.Button(testata, text="Avvia replay", style="Flusso.TButton", command=self.avvia)
            self.avvio.pack(side="right", padx=(10, 0))
            self.pausa = ttk.Button(testata, text="Pausa", command=self.pausa_riprendi, state="disabled")
            self.pausa.pack(side="right")

            corpo = tk.Frame(self.root, bg=sfondo, padx=22, pady=15)
            corpo.pack(fill="both", expand=True)
            metriche = tk.Frame(corpo, bg=sfondo)
            metriche.pack(fill="x")
            metriche.columnconfigure((0, 1, 2), weight=1, uniform="metriche")
            for colonna, (titolo, variabile) in enumerate((
                ("Orario raggiunto nel log", self.orario), ("Prossima chiusura", self.chiusura),
                ("Eventi in attesa nel micro-batch", self.attesa),
            )):
                scheda = tk.Frame(metriche, bg="#E4F0EE", padx=12, pady=7)
                scheda.grid(row=0, column=colonna, sticky="ew", padx=(0, 8) if colonna < 2 else 0)
                self.label(scheda, titolo, 10, tenue, "#E4F0EE").pack(fill="x")
                tk.Label(scheda, textvariable=variabile, font=(font, 17, "bold"), fg=inchiostro, bg="#E4F0EE",
                         anchor="w").pack(fill="x")
            tk.Label(corpo, textvariable=self.finestra, font=(font, 10, "bold"), fg=tenue, bg=sfondo,
                     anchor="w").pack(fill="x", pady=(8, 2))
            self.barra = ttk.Progressbar(corpo, maximum=secondi_finestra, style="Flusso.Horizontal.TProgressbar")
            self.barra.pack(fill="x")

            tabelle = tk.Frame(corpo, bg=sfondo)
            tabelle.pack(fill="both", expand=True, pady=12)
            tabelle.columnconfigure((0, 1), weight=1, uniform="tabelle")
            tabelle.rowconfigure(0, weight=1)
            for colonna, (tabella, titolo, dettaglio, colore, evidenza) in enumerate((
                (EVENT_DRIVEN, "Event-driven · Avvisi",
                 "Articolo esaurito o apertura di un’eccezione di consegna", allarme, "#FCEDE7"),
                (MICRO_BATCH, "Micro-batch · Registro", "Righe del log scritte a fine finestra", accento, "#E6F3EF"),
            )):
                scheda = tk.Frame(tabelle, bg=bianco, highlightbackground=bordo, highlightthickness=1, padx=12, pady=9)
                scheda.grid(row=0, column=colonna, sticky="nsew", padx=(0, 7) if colonna == 0 else (7, 0))
                self.label(scheda, titolo, 17, colore, bianco, grassetto=True).pack(fill="x")
                self.label(scheda, dettaglio, 10, tenue, bianco).pack(fill="x", pady=(0, 6))
                vista = tk.Frame(scheda, bg=bianco)
                vista.pack(fill="both", expand=True)
                intestazioni = ("Log UTC", "Evento", "ID nel log", "Visibile UTC", "Trans.")
                albero = ttk.Treeview(vista, show="headings", columns=intestazioni, height=5, style="Flusso.Treeview")
                for nome, larghezza in zip(intestazioni, (73, 123, 155, 94, 50)):
                    albero.heading(nome, text=nome, anchor="w")
                    albero.column(nome, width=larghezza, minwidth=36, anchor="w")
                scroll = ttk.Scrollbar(vista, orient="vertical", command=albero.yview)
                albero.configure(yscrollcommand=scroll.set)
                scroll.pack(side="right", fill="y")
                albero.pack(fill="both", expand=True)
                albero.tag_configure("ultima_scrittura", background=evidenza)
                self.alberi[tabella] = albero
                self.contatori[tabella] = self.label(scheda, CONTATORI_VUOTI[tabella], 10, tenue, bianco)
                self.contatori[tabella].pack(fill="x", pady=(5, 0))

            tk.Label(corpo, textvariable=self.ultimo_lotto, font=(font, 10, "bold"), fg=accento, bg=sfondo,
                     anchor="w").pack(fill="x", pady=(0, 5))
            piede = tk.Frame(corpo, bg=sfondo)
            piede.pack(fill="x")
            self.label(piede, "Archivio SQLite", 10, tenue, sfondo).pack(side="left", padx=(0, 8))
            ttk.Entry(piede, textvariable=self.percorso, state="readonly").pack(side="left", fill="x", expand=True)
            tk.Label(piede, textvariable=self.esecuzione, font=(font, 10, "bold"), fg=tenue, bg=sfondo).pack(side="right", padx=(8, 0))

        def avvia(self):
            try:
                arrivi, avvisi = tratto_log(database)
                self.flusso = Flusso(percorso, arrivi, avvisi, velocita_schermo=velocita_schermo)
                self.esecuzione.set(f"Esecuzione #{self.flusso.run_id}")
                self.ultimo_lotto.set("In attesa della prima scadenza.")
                for tabella in self.alberi:
                    self.aggiorna(tabella)
                self.avvio.configure(state="disabled")
                self.pausa.configure(text="Pausa", state="normal")
                self.in_pausa = False
                self.tempo_base = 0
                self.orologio_base = time.monotonic_ns()
                self.tic()
            except (OSError, sqlite3.Error, ValueError, KeyError) as errore:
                self.ferma(str(errore), "errore")

        def aggiorna(self, tabella):
            albero = self.alberi[tabella]
            righe = self.flusso.leggi(tabella)
            albero.delete(*albero.get_children())
            if righe:
                *_, ultima, scrittura = righe[0]
                for storico, tipo, evento, visibilita, numero, _ in righe:
                    ora_storica = datetime.fromisoformat(storico)
                    ora_visibile = ora_storica if tabella == EVENT_DRIVEN else ora_log(visibilita)
                    tag = ("ultima_scrittura",) if numero == ultima else ()
                    valori = (f"{ora_storica:%H:%M:%S}", TIPI.get(tipo, tipo), evento, f"{ora_visibile:%H:%M:%S}", numero)
                    albero.insert("", "end", values=valori, tags=tag)
                if tabella == EVENT_DRIVEN:
                    eventi = "avviso registrato" if len(righe) == 1 else "avvisi registrati"
                else:
                    eventi = "evento scritto" if len(righe) == 1 else "eventi scritti"
                transazioni = "transazione" if ultima == 1 else "transazioni"
                ora_scrittura = datetime.fromisoformat(scrittura)
                self.contatori[tabella].configure(
                    text=f"{len(righe)} {eventi} · {ultima} {transazioni} · scrittura {ora_scrittura:%H:%M:%S} UTC"
                )
            else:
                self.contatori[tabella].configure(text=CONTATORI_VUOTI[tabella])

        def tic(self):
            self.timer = None
            trascorsi_ns = (time.monotonic_ns() - self.orologio_base) * velocita_schermo
            self.tempo = int(min(DURATA_NS, self.tempo_base + trascorsi_ns))
            try:
                for tabella in self.flusso.avanza(self.tempo):
                    self.aggiorna(tabella)
                self.aggiorna_orologio()
            except sqlite3.Error as errore:
                self.ferma(str(errore), "errore")
                return
            if self.tempo < DURATA_NS:
                self.timer = self.root.after(50, self.tic)
            else:
                self.ferma(self.ultimo_lotto.get() + "  ·  Replay completato.", "completata")

        def aggiorna_orologio(self):
            self.orario.set(ora_log(self.tempo).strftime("%H:%M:%S UTC"))
            self.attesa.set(str(len(self.flusso.in_attesa)))
            confine = self.flusso.prossimo_confine
            indice = min(NUMERO_FINESTRE, confine // FINESTRA_NS)
            trascorsi_ns = min(FINESTRA_NS, self.tempo - (indice - 1) * FINESTRA_NS)
            secondi = trascorsi_ns / NS
            self.barra.configure(value=secondi)
            self.finestra.set(f"Finestra {indice}/{NUMERO_FINESTRE} · {int(secondi):02d} / {secondi_finestra} s di replay")
            self.chiusura.set(ora_log(confine).strftime("%H:%M:%S UTC") if confine <= DURATA_NS else "Completato")
            if self.flusso.ultimo_lotto is not None:
                t, quanti = self.flusso.ultimo_lotto
                azione = f"{quanti} eventi in una transazione" if quanti else "finestra vuota"
                self.ultimo_lotto.set(f"Ultima chiusura alle {ora_log(t):%H:%M:%S} UTC · {azione}")

        def pausa_riprendi(self):
            if self.in_pausa:
                self.in_pausa = False
                self.pausa.configure(text="Pausa")
                self.tempo_base = self.tempo
                self.orologio_base = time.monotonic_ns()
                self.tic()
            elif self.timer is not None:
                self.root.after_cancel(self.timer)
                self.timer = None
                self.in_pausa = True
                self.pausa.configure(text="Riprendi")

        def chiudi_esecuzione(self, stato):
            if self.flusso is not None:
                try:
                    self.flusso.chiudi(stato)
                finally:
                    self.flusso = None

        def ferma(self, messaggio, stato):
            try:
                self.chiudi_esecuzione(stato)
            except sqlite3.Error as errore:
                messaggio = f"{messaggio} · Chiusura esecuzione: {errore}"
            self.ultimo_lotto.set(messaggio)
            self.avvio.configure(text="Ricomincia", state="normal")
            self.pausa.configure(text="Pausa", state="disabled")

        def alla_chiusura(self, evento):
            if evento.widget is not self.root:
                return
            if self.timer is not None:
                self.root.after_cancel(self.timer)
                self.timer = None
            try:
                self.chiudi_esecuzione("interrotta")
            except sqlite3.Error as errore:
                print(f"Chiusura esecuzione: {errore}")

    Riproduzione().root.mainloop()


if __name__ == "__main__":
    radice = Path(__file__).resolve().parents[1]
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", type=Path, default=radice / "data/order-management.sqlite")
    parser.add_argument("--cartella-output", type=Path, default=radice / "output_demo_sqlite")
    parser.add_argument("--velocita-schermo", type=numero_positivo, default=VELOCITA_SCHERMO_FLUSSO)
    parser.add_argument("--flusso", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    interfaccia_flusso(args.database, args.cartella_output, velocita_schermo=args.velocita_schermo)
