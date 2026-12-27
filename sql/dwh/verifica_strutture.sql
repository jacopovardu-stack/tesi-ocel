-- Ultima azione del setup. Controlla la presenza degli oggetti nel database
-- configurato in Hop, senza creare consuntivi o modificare la fact.
SET NOCOUNT ON;
IF DB_NAME() <> N'LOGISTICS_DWH'
    THROW 51122, 'Controllare il database della connessione Logistica.', 1;

IF OBJECT_ID(N'batch.esecuzioni_consuntivo', N'U') IS NULL
   OR OBJECT_ID(N'batch.consuntivo_ordini', N'U') IS NULL
   OR OBJECT_ID(N'batch.ultimo_consuntivo_ordini', N'V') IS NULL
   OR OBJECT_ID(N'batch.CalcolaConsuntivo', N'P') IS NULL
    THROW 51123, 'Oggetti batch mancanti o non visibili.', 1;

IF OBJECT_ID(N'dwh.DimData', N'U') IS NULL
   OR OBJECT_ID(N'dwh.FactOrdini', N'U') IS NULL
   OR OBJECT_ID(N'dwh.verifiche_ordini', N'U') IS NULL
    THROW 51124, 'Oggetti DWH mancanti o non visibili.', 1;

-- Due anni inclusivi, con il 29 febbraio 2024.
IF (SELECT COUNT(DISTINCT giorno) FROM dwh.DimData
    WHERE giorno BETWEEN '20230101' AND '20241231') <> 731
    THROW 51125, 'Calendario 2023-2024 incompleto.', 1;
