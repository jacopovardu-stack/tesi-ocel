USE [LOGISTICS_DWH];
IF SCHEMA_ID(N'replay') IS NULL EXEC(N'CREATE SCHEMA replay');

IF OBJECT_ID(N'replay.esecuzioni_distribuite', N'U') IS NULL
CREATE TABLE replay.esecuzioni_distribuite (
    run_id bigint PRIMARY KEY,
    stato nvarchar(16) COLLATE Latin1_General_100_BIN2 NOT NULL,
    avvio_utc datetimeoffset(6) NOT NULL,
    termine_utc datetimeoffset(6) NULL,
    inizio_log_utc datetimeoffset(6) NOT NULL,
    fine_log_utc datetimeoffset(6) NOT NULL,
    fattore_replay bigint NOT NULL,
    velocita float NOT NULL
);

IF OBJECT_ID(N'replay.avanzamento', N'U') IS NULL
-- I consumer procedono in autonomia. Il cursore di uno non certifica il lavoro dell’altro.
CREATE TABLE replay.avanzamento (
    run_id bigint NOT NULL REFERENCES replay.esecuzioni_distribuite(run_id),
    percorso nvarchar(16) COLLATE Latin1_General_100_BIN2 NOT NULL,
    posizione bigint NOT NULL,
    PRIMARY KEY (run_id, percorso)
);

IF OBJECT_ID(N'replay.registro_eccezioni', N'U') IS NULL
-- Un singolo fallimento genera un movimento per ciascun ordine coinvolto.
CREATE TABLE replay.registro_eccezioni (
    run_id bigint NOT NULL REFERENCES replay.esecuzioni_distribuite(run_id),
    posizione bigint NOT NULL,
    evento nvarchar(128) COLLATE Latin1_General_100_BIN2 NOT NULL,
    ordine nvarchar(128) COLLATE Latin1_General_100_BIN2 NOT NULL,
    collo nvarchar(128) COLLATE Latin1_General_100_BIN2 NOT NULL,
    movimento nvarchar(16) COLLATE Latin1_General_100_BIN2 NOT NULL CHECK (movimento IN ('apertura', 'chiusura')),
    storico_utc datetimeoffset(6) NOT NULL,
    emissione_ns bigint NOT NULL,
    invio_utc datetimeoffset(6) NOT NULL,
    scrittura_utc datetimeoffset(6) NOT NULL,
    PRIMARY KEY (run_id, evento, ordine, collo, movimento)
);

IF OBJECT_ID(N'replay.finestre_micro_batch', N'U') IS NULL
CREATE TABLE replay.finestre_micro_batch (
    run_id bigint NOT NULL REFERENCES replay.esecuzioni_distribuite(run_id),
    chiusura_ns bigint NOT NULL,
    posizione bigint NOT NULL,
    eventi bigint NOT NULL,
    ordini_aggiornati bigint NOT NULL,
    scrittura_utc datetimeoffset(6) NOT NULL,
    PRIMARY KEY (run_id, chiusura_ns)
);

IF OBJECT_ID(N'replay.eventi_micro_batch', N'U') IS NULL
CREATE TABLE replay.eventi_micro_batch (
    run_id bigint NOT NULL,
    chiusura_ns bigint NOT NULL,
    posizione bigint NOT NULL,
    evento nvarchar(128) COLLATE Latin1_General_100_BIN2 NOT NULL,
    tipo nvarchar(128) COLLATE Latin1_General_100_BIN2 NOT NULL,
    storico_utc datetimeoffset(6) NOT NULL,
    emissione_ns bigint NOT NULL,
    FOREIGN KEY (run_id, chiusura_ns) REFERENCES replay.finestre_micro_batch(run_id, chiusura_ns),
    PRIMARY KEY (run_id, posizione),
    UNIQUE (run_id, evento)
);

IF OBJECT_ID(N'replay.stato_micro_batch', N'U') IS NULL
-- Per ricostruire un taglio prendere l’ultimo stato di ogni ordine fino alla chiusura inclusa.
CREATE TABLE replay.stato_micro_batch (
    run_id bigint NOT NULL,
    chiusura_ns bigint NOT NULL,
    ordine nvarchar(128) COLLATE Latin1_General_100_BIN2 NOT NULL,
    previsti bigint NOT NULL,
    consegnati bigint NOT NULL,
    colli bigint NOT NULL,
    prima datetimeoffset(0) NULL,
    completa datetimeoffset(0) NULL,
    tentativi bigint NOT NULL,
    eccezioni bigint NOT NULL,
    FOREIGN KEY (run_id, chiusura_ns) REFERENCES replay.finestre_micro_batch(run_id, chiusura_ns),
    PRIMARY KEY (run_id, chiusura_ns, ordine)
);

IF OBJECT_ID(N'replay.profili_broker', N'U') IS NULL
CREATE TABLE replay.profili_broker (
    run_id bigint PRIMARY KEY REFERENCES replay.esecuzioni_distribuite(run_id),
    riferimento_run_id bigint NULL REFERENCES replay.profili_broker(run_id),
    servizio_min_ms bigint NOT NULL,
    servizio_max_ms bigint NOT NULL,
    seme bigint NOT NULL
);

-- I profili conservano gli input originali. Le prove precedenti usavano stress.
IF COL_LENGTH(N'replay.profili_broker', N'modalita_temporale') IS NULL
    ALTER TABLE replay.profili_broker ADD modalita_temporale varchar(16) NOT NULL
        CONSTRAINT DF_broker_modalita DEFAULT ('stress')
        CHECK (modalita_temporale IN ('stress','proporzionale'));

IF OBJECT_ID(N'replay.profili_riordino', N'U') IS NULL
CREATE TABLE replay.profili_riordino (
    run_id bigint PRIMARY KEY REFERENCES replay.profili_broker(run_id),
    evento_trattenuto nvarchar(128) COLLATE Latin1_General_100_BIN2 NOT NULL,
    confine_ns bigint NOT NULL,
    attesa_ms bigint NOT NULL CHECK (attesa_ms > 0)
);

-- Solo trasporto casuale prima della FIFO. Il seme resta in profili_broker.
-- I quantili sono teorici e in tempo reale. Le prove precedenti restano valide.
IF OBJECT_ID(N'replay.profili_trasporto', N'U') IS NULL
CREATE TABLE replay.profili_trasporto (
    run_id bigint PRIMARY KEY REFERENCES replay.profili_broker(run_id),
    profilo varchar(16) NOT NULL,
    distribuzione varchar(16) NOT NULL,
    mediana_ms int NOT NULL CHECK (mediana_ms > 0),
    p95_ms int NOT NULL,
    CONSTRAINT CK_profili_trasporto_quantili CHECK (p95_ms >= mediana_ms)
);

IF OBJECT_ID(N'replay.profili_raffica', N'U') IS NULL
CREATE TABLE replay.profili_raffica (
    run_id bigint PRIMARY KEY REFERENCES replay.profili_broker(run_id),
    chiusura_ns bigint NOT NULL,
    numero_eventi bigint NOT NULL CHECK (numero_eventi > 1)
);

-- Le prove storiche avevano una sola raffica nella prima finestra.
-- Un valore positivo ripete la raffica ogni N finestre a partire dalla prima.
IF COL_LENGTH(N'replay.profili_raffica', N'ogni_finestre') IS NULL
    ALTER TABLE replay.profili_raffica ADD ogni_finestre int NOT NULL
        CONSTRAINT DF_raffica_frequenza DEFAULT (0) CHECK (ogni_finestre >= 0);

IF OBJECT_ID(N'replay.misure_latenza', N'U') IS NULL
-- Per confrontare i percorsi abbinare lo stesso evento della stessa esecuzione.
CREATE TABLE replay.misure_latenza (
    run_id bigint NOT NULL REFERENCES replay.profili_broker(run_id),
    percorso nvarchar(16) COLLATE Latin1_General_100_BIN2 NOT NULL CHECK (percorso IN ('event-driven', 'micro-batch')),
    posizione bigint NOT NULL,
    evento nvarchar(128) COLLATE Latin1_General_100_BIN2 NULL,
    chiusura_ns bigint NOT NULL,
    pianificato_ns bigint NOT NULL,
    invio_ns bigint NOT NULL,
    ingresso_broker_ns bigint NOT NULL,
    servizio_broker_ns bigint NOT NULL,
    disponibile_broker_ns bigint NOT NULL,
    ricezione_ns bigint NOT NULL,
    pubblicazione_ns bigint NULL,
    posizione_arrivo bigint NOT NULL,
    ritardo_trasporto_ns bigint NOT NULL CHECK (ritardo_trasporto_ns >= 0),
    inizio_elaborazione_ns bigint NULL,
    CHECK (inizio_elaborazione_ns IS NULL OR (ricezione_ns <= inizio_elaborazione_ns
           AND (pubblicazione_ns IS NULL OR inizio_elaborazione_ns <= pubblicazione_ns))),
    PRIMARY KEY (run_id, percorso, posizione),
    CHECK (pianificato_ns <= invio_ns
           AND invio_ns <= ingresso_broker_ns
           AND servizio_broker_ns >= 0
           AND ingresso_broker_ns + servizio_broker_ns + ritardo_trasporto_ns <= disponibile_broker_ns
           AND disponibile_broker_ns <= ricezione_ns
           AND (pubblicazione_ns IS NULL OR ricezione_ns <= pubblicazione_ns))
);

-- La scala storica è una conversione di lettura. I timestamp restano immutati.
IF COL_LENGTH(N'replay.latenze_replay', N'accelerazione') IS NULL
EXEC(N'CREATE OR ALTER VIEW replay.latenze_replay AS
SELECT m.run_id, percorso, posizione, evento, chiusura_ns,
       (invio_ns - pianificato_ns) / 1000000.0 AS ritardo_invio_ms,
       (ingresso_broker_ns - invio_ns) / 1000000.0 AS invio_a_broker_ms,
       (disponibile_broker_ns - ingresso_broker_ns - servizio_broker_ns - ritardo_trasporto_ns)
           / 1000000.0 AS coda_broker_ms,
       servizio_broker_ns / 1000000.0 AS servizio_broker_ms,
       (ricezione_ns - disponibile_broker_ns) / 1000000.0 AS disponibile_a_ricezione_ms,
       (pubblicazione_ns - ricezione_ns) / 1000000.0 AS ricezione_a_pubblicazione_ms,
       (pubblicazione_ns - invio_ns) / 1000000.0 AS invio_a_pubblicazione_ms,
       (pubblicazione_ns - pianificato_ns) / 1000000.0 AS pianificato_a_pubblicazione_ms,
       posizione_arrivo,
       ritardo_trasporto_ns / 1000000.0 AS ritardo_trasporto_ms,
       (inizio_elaborazione_ns - ricezione_ns) / 1000000.0 AS attesa_elaborazione_ms,
       b.modalita_temporale, r.fattore_replay * r.velocita AS accelerazione,
       (pubblicazione_ns - pianificato_ns) / 1000000.0 * r.fattore_replay * r.velocita
           AS latenza_equivalente_storica_ms
FROM replay.misure_latenza m
JOIN replay.profili_broker b ON b.run_id=m.run_id
JOIN replay.esecuzioni_distribuite r ON r.run_id=m.run_id;');

-- Una configurazione per ogni nuova esecuzione. Le prove precedenti restano invariate.
IF OBJECT_ID(N'replay.configurazioni', N'U') IS NULL
-- Per i confronti appaiati tenere fissi campagna, modalità e replica e variare lo scenario.
CREATE TABLE replay.configurazioni (
    run_id bigint PRIMARY KEY REFERENCES replay.esecuzioni_distribuite(run_id),
    finestra_minuti int NOT NULL CHECK (finestra_minuti > 0),
    usa_raw bit NOT NULL,
    replica int NOT NULL CHECK (replica > 0),
    commit_git varchar(64) NULL,
    impronta_sha256 char(64) NOT NULL,
    protocollo nvarchar(40) NOT NULL,
    porta int NULL,
    autenticazione nvarchar(40) NOT NULL,
    cifrata bit NOT NULL
);

-- I replay manuali mantengono entrambi i campi a NULL.
IF COL_LENGTH(N'replay.configurazioni', N'campagna') IS NULL
    ALTER TABLE replay.configurazioni ADD campagna nvarchar(64) NULL, scenario char(1) NULL;

-- CPU cumulata dal lancio, incluso il precaricamento. I picchi dei singoli
-- processi possono avvenire in momenti diversi e non vanno sommati.
IF OBJECT_ID(N'replay.risorse_processi', N'U') IS NULL
CREATE TABLE replay.risorse_processi (
    run_id bigint NOT NULL REFERENCES replay.esecuzioni_distribuite(run_id),
    ruolo varchar(16) NOT NULL,
    cpu_ms float NOT NULL CHECK (cpu_ms >= 0),
    picco_ram_byte bigint NULL CHECK (picco_ram_byte >= 0),
    PRIMARY KEY (run_id, ruolo)
);
