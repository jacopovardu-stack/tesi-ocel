CREATE TABLE IF NOT EXISTS esecuzioni_distribuite (
    run_id INTEGER PRIMARY KEY,
    stato TEXT NOT NULL,
    avvio_utc TEXT NOT NULL,
    termine_utc TEXT,
    inizio_log_utc TEXT NOT NULL,
    fine_log_utc TEXT NOT NULL,
    fattore_replay INTEGER NOT NULL,
    velocita REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS avanzamento (
    run_id INTEGER NOT NULL REFERENCES esecuzioni_distribuite(run_id),
    percorso TEXT NOT NULL,
    posizione INTEGER NOT NULL,
    PRIMARY KEY (run_id, percorso)
);
CREATE TABLE IF NOT EXISTS registro_eccezioni (
    run_id INTEGER NOT NULL REFERENCES esecuzioni_distribuite(run_id),
    posizione INTEGER NOT NULL,
    evento TEXT NOT NULL,
    ordine TEXT NOT NULL,
    collo TEXT NOT NULL,
    movimento TEXT NOT NULL CHECK (movimento IN ('apertura', 'chiusura')),
    storico_utc TEXT NOT NULL,
    emissione_ns INTEGER NOT NULL,
    invio_utc TEXT NOT NULL,
    scrittura_utc TEXT NOT NULL,
    PRIMARY KEY (run_id, evento, ordine, collo, movimento)
);
CREATE TABLE IF NOT EXISTS finestre_micro_batch (
    run_id INTEGER NOT NULL REFERENCES esecuzioni_distribuite(run_id),
    chiusura_ns INTEGER NOT NULL,
    posizione INTEGER NOT NULL,
    eventi INTEGER NOT NULL,
    ordini_aggiornati INTEGER NOT NULL,
    scrittura_utc TEXT NOT NULL,
    PRIMARY KEY (run_id, chiusura_ns)
);
CREATE TABLE IF NOT EXISTS eventi_micro_batch (
    run_id INTEGER NOT NULL,
    chiusura_ns INTEGER NOT NULL,
    posizione INTEGER NOT NULL,
    evento TEXT NOT NULL,
    tipo TEXT NOT NULL,
    storico_utc TEXT NOT NULL,
    emissione_ns INTEGER NOT NULL,
    FOREIGN KEY (run_id, chiusura_ns) REFERENCES finestre_micro_batch(run_id, chiusura_ns),
    PRIMARY KEY (run_id, posizione),
    UNIQUE (run_id, evento)
);
CREATE TABLE IF NOT EXISTS stato_micro_batch (
    run_id INTEGER NOT NULL,
    chiusura_ns INTEGER NOT NULL,
    ordine TEXT NOT NULL,
    previsti INTEGER NOT NULL,
    consegnati INTEGER NOT NULL,
    colli INTEGER NOT NULL,
    prima TEXT NOT NULL,
    completa TEXT NOT NULL,
    tentativi INTEGER NOT NULL,
    eccezioni INTEGER NOT NULL,
    FOREIGN KEY (run_id, chiusura_ns) REFERENCES finestre_micro_batch(run_id, chiusura_ns),
    PRIMARY KEY (run_id, chiusura_ns, ordine)
);
CREATE TABLE IF NOT EXISTS profili_broker (
    run_id INTEGER PRIMARY KEY REFERENCES esecuzioni_distribuite(run_id),
    riferimento_run_id INTEGER REFERENCES profili_broker(run_id),
    servizio_min_ms INTEGER NOT NULL,
    servizio_max_ms INTEGER NOT NULL,
    seme INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS profili_riordino (
    run_id INTEGER PRIMARY KEY REFERENCES profili_broker(run_id),
    evento_trattenuto TEXT NOT NULL,
    confine_ns INTEGER NOT NULL,
    attesa_ms INTEGER NOT NULL CHECK (attesa_ms > 0)
);
CREATE TABLE IF NOT EXISTS profili_raffica (
    run_id INTEGER PRIMARY KEY REFERENCES profili_broker(run_id),
    chiusura_ns INTEGER NOT NULL,
    numero_eventi INTEGER NOT NULL CHECK (numero_eventi > 1)
);
CREATE TABLE IF NOT EXISTS misure_latenza (
    run_id INTEGER NOT NULL REFERENCES profili_broker(run_id),
    percorso TEXT NOT NULL CHECK (percorso IN ('event-driven', 'micro-batch')),
    posizione INTEGER NOT NULL,
    evento TEXT,
    chiusura_ns INTEGER NOT NULL,
    pianificato_ns INTEGER NOT NULL,
    invio_ns INTEGER NOT NULL,
    ingresso_broker_ns INTEGER NOT NULL,
    servizio_broker_ns INTEGER NOT NULL,
    disponibile_broker_ns INTEGER NOT NULL,
    ricezione_ns INTEGER NOT NULL,
    pubblicazione_ns INTEGER,
    PRIMARY KEY (run_id, percorso, posizione),
    CHECK (pianificato_ns <= invio_ns
           AND invio_ns <= ingresso_broker_ns
           AND servizio_broker_ns >= 0
           AND ingresso_broker_ns + servizio_broker_ns <= disponibile_broker_ns
           AND disponibile_broker_ns <= ricezione_ns
           AND (pubblicazione_ns IS NULL OR ricezione_ns <= pubblicazione_ns))
);
