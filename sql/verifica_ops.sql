-- Collaudo della demo 15:00-17:00 UTC dopo crea_ops.sql. Eseguire in SSMS.
USE LOGISTICS_DWH;
SET XACT_ABORT ON;
DECLARE @run_id bigint = 14;

IF NOT EXISTS (SELECT 1 FROM replay.esecuzioni_distribuite
               WHERE run_id = @run_id AND stato = 'completata')
   OR (SELECT COUNT(*) FROM raw.eventi WHERE run_id = @run_id) <> 18809
    THROW 51000, 'Selezionare un replay della demo completato con RAW.', 1;

BEGIN TRANSACTION;
EXEC ops.sp_GestisciEccezioneConsegna @run_id;
EXEC ops.sp_GestisciIndisponibilitaArticolo @run_id;

SELECT * INTO #prima_consegne FROM ops.eccezioni_consegna WHERE run_id = @run_id;
SELECT * INTO #prima_scorte FROM ops.indisponibilita_articoli WHERE run_id = @run_id;

-- Reinvio di un fallimento già risolto e di un esaurimento ancora aperto.
EXEC ops.sp_GestisciEccezioneConsegna @run_id, N'fail_p-660995_273';
EXEC ops.sp_GestisciIndisponibilitaArticolo @run_id, N'out_of_stock_i-886960';

IF EXISTS (SELECT * FROM ops.eccezioni_consegna WHERE run_id = @run_id EXCEPT SELECT * FROM #prima_consegne)
OR EXISTS (SELECT * FROM ops.indisponibilita_articoli WHERE run_id = @run_id EXCEPT SELECT * FROM #prima_scorte)
    THROW 51001, 'Il reinvio ha cambiato i risultati.', 1;

IF (SELECT COUNT(*) FROM #prima_consegne) <> 191
OR (SELECT SUM(numero_tentativi) FROM #prima_consegne) <> 273
OR EXISTS (SELECT 1 FROM #prima_consegne WHERE stato = 'APERTA')
OR (SELECT COUNT(*) FROM #prima_scorte) <> 1433
OR (SELECT COUNT(*) FROM #prima_scorte WHERE stato = 'INDISPONIBILE') <> 8
OR (SELECT COUNT(*) FROM #prima_scorte WHERE stato = 'RIORDINATO') <> 38
OR (SELECT COUNT(*) FROM #prima_scorte WHERE stato = 'PRELEVATO') <> 1387
    THROW 51002, 'Conteggi OPS discordanti rispetto alla demo.', 1;

DROP TABLE #prima_consegne, #prima_scorte;
COMMIT;

SELECT stato, COUNT(*) AS episodi, SUM(numero_tentativi) AS tentativi
FROM ops.eccezioni_consegna WHERE run_id = @run_id GROUP BY stato;

SELECT stato, COUNT(*) AS episodi
FROM ops.indisponibilita_articoli WHERE run_id = @run_id GROUP BY stato;
