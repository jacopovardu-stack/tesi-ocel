-- Prima configurazione in SSMS, dopo la creazione dello schema replay.
USE LOGISTICS_DWH;
SET NOCOUNT ON;
SET XACT_ABORT ON;

BEGIN TRANSACTION;
IF SCHEMA_ID(N'dwh') IS NULL EXEC(N'CREATE SCHEMA dwh');

IF OBJECT_ID(N'dwh.DimData', N'U') IS NULL
CREATE TABLE dwh.DimData (
    giorno date PRIMARY KEY,
    anno AS YEAR(giorno),
    trimestre AS DATEPART(quarter, giorno),
    mese AS MONTH(giorno),
    giorno_mese AS DAY(giorno),
    -- Lunedì = 1, domenica = 7 indipendentemente da DATEFIRST.
    giorno_settimana AS (DATEDIFF(day, DATEFROMPARTS(1900, 1, 1), giorno) % 7 + 1)
);

-- Anni interi del log Order Management v3, incluso il 29 febbraio 2024.
DECLARE @inizio date = DATEFROMPARTS(2023, 1, 1),
        @fine date = DATEFROMPARTS(2025, 1, 1);
WITH calendario AS (
    SELECT @inizio AS giorno
    UNION ALL
    SELECT DATEADD(day, 1, giorno) FROM calendario
    WHERE DATEADD(day, 1, giorno) < @fine
)
INSERT INTO dwh.DimData (giorno)
SELECT c.giorno FROM calendario c
WHERE NOT EXISTS (SELECT 1 FROM dwh.DimData d WHERE d.giorno = c.giorno)
OPTION (MAXRECURSION 0);

-- Un solo stato corrente per ordine nell'ambito di una prova.
IF OBJECT_ID(N'dwh.FactOrdini', N'U') IS NULL
CREATE TABLE dwh.FactOrdini (
    run_id bigint NOT NULL REFERENCES replay.esecuzioni_distribuite(run_id),
    ordine nvarchar(128) COLLATE Latin1_General_100_BIN2 NOT NULL,
    cliente nvarchar(128) COLLATE Latin1_General_100_BIN2 NOT NULL,
    fino_a_utc datetimeoffset(6) NOT NULL,
    inserimento_utc datetimeoffset(0) NOT NULL,
    conferma_utc datetimeoffset(0) NULL,
    pagamento_utc datetimeoffset(0) NULL,
    prima_consegna_utc datetimeoffset(0) NULL,
    consegna_completa_utc datetimeoffset(0) NULL,
    articoli_previsti int NOT NULL CHECK (articoli_previsti > 0),
    articoli_consegnati int NOT NULL,
    colli int NOT NULL CHECK (colli >= 0),
    tentativi_falliti int NOT NULL CHECK (tentativi_falliti >= 0),
    eccezioni_aperte int NOT NULL,
    giorno_inserimento AS CONVERT(date, SWITCHOFFSET(inserimento_utc, 0)) PERSISTED,
    giorno_conferma AS CONVERT(date, SWITCHOFFSET(conferma_utc, 0)) PERSISTED,
    giorno_pagamento AS CONVERT(date, SWITCHOFFSET(pagamento_utc, 0)) PERSISTED,
    giorno_prima_consegna AS CONVERT(date, SWITCHOFFSET(prima_consegna_utc, 0)) PERSISTED,
    giorno_consegna_completa AS CONVERT(date, SWITCHOFFSET(consegna_completa_utc, 0)) PERSISTED,
    tempo_prima_consegna_s AS DATEDIFF_BIG(second, inserimento_utc, prima_consegna_utc),
    tempo_consegna_completa_s AS DATEDIFF_BIG(second, inserimento_utc, consegna_completa_utc),
    stato AS (CASE WHEN articoli_consegnati = 0 THEN 'APERTO'
                   WHEN articoli_consegnati = articoli_previsti THEN 'COMPLETO'
                   ELSE 'PARZIALE' END),
    PRIMARY KEY (run_id, ordine),
    FOREIGN KEY (giorno_inserimento) REFERENCES dwh.DimData(giorno),
    FOREIGN KEY (giorno_conferma) REFERENCES dwh.DimData(giorno),
    FOREIGN KEY (giorno_pagamento) REFERENCES dwh.DimData(giorno),
    FOREIGN KEY (giorno_prima_consegna) REFERENCES dwh.DimData(giorno),
    FOREIGN KEY (giorno_consegna_completa) REFERENCES dwh.DimData(giorno),
    CHECK (articoli_consegnati BETWEEN 0 AND articoli_previsti),
    CHECK (eccezioni_aperte BETWEEN 0 AND colli AND eccezioni_aperte <= tentativi_falliti),
    CHECK (inserimento_utc < fino_a_utc AND conferma_utc < fino_a_utc
           AND pagamento_utc < fino_a_utc AND prima_consegna_utc < fino_a_utc
           AND consegna_completa_utc < fino_a_utc),
    CHECK ((articoli_consegnati = 0 AND prima_consegna_utc IS NULL)
        OR (articoli_consegnati > 0 AND prima_consegna_utc IS NOT NULL)),
    CHECK ((articoli_consegnati < articoli_previsti AND consegna_completa_utc IS NULL)
        OR (articoli_consegnati = articoli_previsti AND consegna_completa_utc IS NOT NULL)),
    CHECK (inserimento_utc <= prima_consegna_utc AND prima_consegna_utc <= consegna_completa_utc)
);
COMMIT;

SELECT COUNT(*) AS giorni, MIN(giorno) AS dal, MAX(giorno) AS al FROM dwh.DimData;
SELECT COUNT(*) AS righe_fact FROM dwh.FactOrdini;
