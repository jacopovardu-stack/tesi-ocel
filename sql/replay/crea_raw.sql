-- Eseguibile anche da SSMS. Il consumer usa una transazione per lo schema.
USE [LOGISTICS_DWH];
IF SCHEMA_ID(N'raw') IS NULL EXEC(N'CREATE SCHEMA raw');

IF OBJECT_ID(N'raw.eventi', N'U') IS NULL
-- La posizione identifica il punto del flusso. Il tempo storico determina invece il taglio del consuntivo.
CREATE TABLE raw.eventi (
    run_id bigint NOT NULL,
    event_id nvarchar(128) COLLATE Latin1_General_100_BIN2 NOT NULL,
    event_type nvarchar(128) COLLATE Latin1_General_100_BIN2 NOT NULL,
    event_time datetimeoffset(0) NOT NULL,
    emission_time datetimeoffset(6) NULL,
    ingestion_time datetime2(7) NOT NULL DEFAULT SYSUTCDATETIME(),
    broker_position bigint NOT NULL,
    PRIMARY KEY (run_id, event_id),
    UNIQUE (run_id, broker_position)
);

IF OBJECT_ID(N'raw.oggetti', N'U') IS NULL
CREATE TABLE raw.oggetti (
    run_id bigint NOT NULL,
    object_id nvarchar(128) COLLATE Latin1_General_100_BIN2 NOT NULL,
    object_type nvarchar(128) COLLATE Latin1_General_100_BIN2 NOT NULL,
    first_seen_utc datetime2(7) NOT NULL DEFAULT SYSUTCDATETIME(),
    PRIMARY KEY (run_id, object_id)
);

IF OBJECT_ID(N'raw.eventi_oggetti', N'U') IS NULL
-- Conservare il ruolo evita di confondere oggetti dello stesso tipo coinvolti nello stesso evento.
CREATE TABLE raw.eventi_oggetti (
    run_id bigint NOT NULL,
    event_id nvarchar(128) COLLATE Latin1_General_100_BIN2 NOT NULL,
    object_id nvarchar(128) COLLATE Latin1_General_100_BIN2 NOT NULL,
    qualifier nvarchar(128) COLLATE Latin1_General_100_BIN2 NOT NULL,
    PRIMARY KEY (run_id, event_id, object_id, qualifier),
    FOREIGN KEY (run_id, event_id) REFERENCES raw.eventi(run_id, event_id),
    FOREIGN KEY (run_id, object_id) REFERENCES raw.oggetti(run_id, object_id)
);

IF OBJECT_ID(N'raw.attributi_oggetti', N'U') IS NULL
-- Le variazioni sono storiche. Usare il valore finale anticiperebbe informazioni ai tagli precedenti.
CREATE TABLE raw.attributi_oggetti (
    run_id bigint NOT NULL,
    object_id nvarchar(128) COLLATE Latin1_General_100_BIN2 NOT NULL,
    data_variazione datetimeoffset(0) NOT NULL,
    campo nvarchar(32) NOT NULL,
    valore_numerico decimal(19,4) NULL,
    valore_testo nvarchar(128) NULL,
    ingestion_time datetime2(7) NOT NULL DEFAULT SYSUTCDATETIME(),
    PRIMARY KEY (run_id, object_id, data_variazione, campo),
    FOREIGN KEY (run_id, object_id) REFERENCES raw.oggetti(run_id, object_id),
    CHECK ((valore_numerico IS NULL AND valore_testo IS NOT NULL)
        OR (valore_numerico IS NOT NULL AND valore_testo IS NULL))
);

IF OBJECT_ID(N'raw.relazioni_oggetti', N'U') IS NULL
-- La prima evidenza osservabile del legame può essere successiva alla sua creazione effettiva.
CREATE TABLE raw.relazioni_oggetti (
    run_id bigint NOT NULL,
    source_id nvarchar(128) COLLATE Latin1_General_100_BIN2 NOT NULL,
    target_id nvarchar(128) COLLATE Latin1_General_100_BIN2 NOT NULL,
    qualifier nvarchar(128) COLLATE Latin1_General_100_BIN2 NOT NULL,
    event_id nvarchar(128) COLLATE Latin1_General_100_BIN2 NULL,
    ingestion_time datetime2(7) NOT NULL DEFAULT SYSUTCDATETIME(),
    PRIMARY KEY (run_id, source_id, target_id, qualifier),
    FOREIGN KEY (run_id, source_id) REFERENCES raw.oggetti(run_id, object_id),
    FOREIGN KEY (run_id, target_id) REFERENCES raw.oggetti(run_id, object_id),
    FOREIGN KEY (run_id, event_id) REFERENCES raw.eventi(run_id, event_id)
);
