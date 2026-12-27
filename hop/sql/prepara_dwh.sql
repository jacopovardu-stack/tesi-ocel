-- Preparazione del modello dimensionale in LOGISTICS_DWH.
-- Il calendario e la struttura della fact vengono confermati in questa azione.
-- La pubblicazione delle righe per ordine avviene in una transazione successiva.
USE LOGISTICS_DWH;
SET NOCOUNT ON;
SET XACT_ABORT ON;

BEGIN TRANSACTION;
IF SCHEMA_ID(N'dwh') IS NULL EXEC(N'CREATE SCHEMA dwh');

-- Una sola dimensione serve le cinque date del ciclo dell'ordine.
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

-- Le esecuzioni successive integrano solo i giorni mancanti.
-- Il calendario supera il limite predefinito di ricorsione della CTE.
INSERT INTO dwh.DimData (giorno)
SELECT c.giorno FROM calendario c
WHERE NOT EXISTS (SELECT 1 FROM dwh.DimData d WHERE d.giorno = c.giorno)
OPTION (MAXRECURSION 0);

-- Un solo stato corrente per ordine nell'ambito di una prova.
-- La chiave composta permette di conservare più prove dello stesso ordine.
-- fino_a_utc identifica il limite storico esclusivo dello stato pubblicato.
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
    -- Prima si normalizza in UTC, poi si estrae la data da collegare a DimData.
    -- Le fasi ancora da raggiungere restano prive di data e durata.
    giorno_inserimento AS CONVERT(date, SWITCHOFFSET(inserimento_utc, 0)) PERSISTED,
    giorno_conferma AS CONVERT(date, SWITCHOFFSET(conferma_utc, 0)) PERSISTED,
    giorno_pagamento AS CONVERT(date, SWITCHOFFSET(pagamento_utc, 0)) PERSISTED,
    giorno_prima_consegna AS CONVERT(date, SWITCHOFFSET(prima_consegna_utc, 0)) PERSISTED,
    giorno_consegna_completa AS CONVERT(date, SWITCHOFFSET(consegna_completa_utc, 0)) PERSISTED,
    tempo_prima_consegna_s AS DATEDIFF_BIG(second, inserimento_utc, prima_consegna_utc),
    tempo_consegna_completa_s AS DATEDIFF_BIG(second, inserimento_utc, consegna_completa_utc),
    -- Lo stato dipende dagli articoli consegnati. Un collo può contenerne più di uno.
    stato AS (CASE WHEN articoli_consegnati = 0 THEN 'APERTO'
                   WHEN articoli_consegnati = articoli_previsti THEN 'COMPLETO'
                   ELSE 'PARZIALE' END),
    PRIMARY KEY (run_id, ordine),
    FOREIGN KEY (giorno_inserimento) REFERENCES dwh.DimData(giorno),
    FOREIGN KEY (giorno_conferma) REFERENCES dwh.DimData(giorno),
    FOREIGN KEY (giorno_pagamento) REFERENCES dwh.DimData(giorno),
    FOREIGN KEY (giorno_prima_consegna) REFERENCES dwh.DimData(giorno),
    FOREIGN KEY (giorno_consegna_completa) REFERENCES dwh.DimData(giorno),
    -- I vincoli controllano quantità, coerenza delle tappe e rispetto del taglio.
    -- Il confronto con una data NULL lascia ammissibili le tappe ancora aperte.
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


-- La chiave di DimData assicura l'unicità. Il conteggio nel periodo verifica
-- la copertura di tutti i giorni, compreso quello bisestile.
IF (SELECT COUNT(*) FROM dwh.DimData WHERE giorno BETWEEN '20230101' AND '20241231')<>731
    THROW 51104, 'Calendario incompleto.', 1;

-- La mappa collega ogni finestra al suo consuntivo. Una ripresa riusa il
-- riferimento già verificato per la stessa coppia di prova e chiusura.
IF OBJECT_ID(N'dwh.verifiche_ordini', N'U') IS NULL
CREATE TABLE dwh.verifiche_ordini (
    run_id bigint REFERENCES replay.esecuzioni_distribuite(run_id),
    chiusura_ns bigint NOT NULL,
    id_consuntivo bigint NOT NULL REFERENCES batch.esecuzioni_consuntivo(id_consuntivo),
    PRIMARY KEY (run_id, chiusura_ns)
);
