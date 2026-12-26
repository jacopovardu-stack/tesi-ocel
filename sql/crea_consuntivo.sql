USE [LOGISTICS_DWH];
IF SCHEMA_ID(N'batch') IS NULL EXEC(N'CREATE SCHEMA batch');

IF OBJECT_ID(N'batch.esecuzioni_consuntivo', N'U') IS NULL
CREATE TABLE batch.esecuzioni_consuntivo (
    id_consuntivo bigint IDENTITY PRIMARY KEY,
    avvio_utc datetime2(7) NOT NULL,
    fino_a_utc datetimeoffset(6) NULL,
    ordini int NOT NULL DEFAULT 0,
    calcolo_ms decimal(18,3) NOT NULL DEFAULT 0
);

IF OBJECT_ID(N'batch.consuntivo_ordini', N'U') IS NULL
CREATE TABLE batch.consuntivo_ordini (
    id_consuntivo bigint NOT NULL REFERENCES batch.esecuzioni_consuntivo(id_consuntivo),
    ordine nvarchar(128) COLLATE Latin1_General_100_BIN2 NOT NULL,
    inserimento_utc datetimeoffset(0) NOT NULL,
    articoli_previsti int NOT NULL CHECK (articoli_previsti > 0),
    articoli_consegnati int NOT NULL,
    colli int NOT NULL CHECK (colli >= 0),
    prima_consegna_utc datetimeoffset(0) NULL,
    consegna_completa_utc datetimeoffset(0) NULL,
    tentativi_falliti int NOT NULL CHECK (tentativi_falliti >= 0),
    eccezioni_aperte int NOT NULL,
    tempo_consegna_completa_s bigint NULL CHECK (tempo_consegna_completa_s >= 0),
    PRIMARY KEY (id_consuntivo, ordine),
    CHECK (articoli_consegnati BETWEEN 0 AND articoli_previsti),
    CHECK (eccezioni_aperte BETWEEN 0 AND colli),
    CHECK ((articoli_consegnati = articoli_previsti AND consegna_completa_utc IS NOT NULL
            AND tempo_consegna_completa_s IS NOT NULL)
        OR (articoli_consegnati < articoli_previsti AND consegna_completa_utc IS NULL
            AND tempo_consegna_completa_s IS NULL))
);

IF OBJECT_ID(N'batch.ultimo_consuntivo_ordini', N'V') IS NULL
EXEC(N'CREATE VIEW batch.ultimo_consuntivo_ordini AS
    SELECT o.*, e.fino_a_utc
    FROM batch.consuntivo_ordini o
    JOIN batch.esecuzioni_consuntivo e ON e.id_consuntivo = o.id_consuntivo
    WHERE o.id_consuntivo = (SELECT MAX(id_consuntivo) FROM batch.esecuzioni_consuntivo)');
