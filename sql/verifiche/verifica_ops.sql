-- Controlla gli episodi già pubblicati dalla demo e annulla le scritture di prova.
IF @@TRANCOUNT > 0 OR (@@OPTIONS & 2) = 2
BEGIN
    RAISERROR('Usare una sessione SSMS senza transazioni aperte o implicite.', 16, 1);
    RETURN;
END;
USE LOGISTICS_DWH;
SET XACT_ABORT ON;
-- Si cerca un replay completato con RAW. Il numero più alto in assoluto può appartenere a una prova interrotta.
DECLARE @run_id bigint = (
    SELECT MAX(e.run_id) FROM replay.esecuzioni_distribuite e
    WHERE e.stato = 'completata'
      AND EXISTS (SELECT 1 FROM raw.eventi r WHERE r.run_id = e.run_id)
);

IF NOT EXISTS (SELECT 1 FROM replay.esecuzioni_distribuite
               WHERE run_id = @run_id AND stato = 'completata')
   OR (SELECT COUNT(*) FROM raw.eventi WHERE run_id = @run_id) <> 18809
    THROW 51000, 'Selezionare un replay della demo completato con RAW.', 1;

BEGIN TRANSACTION;
SELECT * INTO #prima_consegne FROM ops.eccezioni_consegna WHERE run_id = @run_id;
SELECT * INTO #prima_scorte FROM ops.indisponibilita_articoli WHERE run_id = @run_id;

-- Il ricalcolo completo deve lasciare invariato il risultato del consumer.
EXEC ops.sp_GestisciEccezioneConsegna @run_id;
EXEC ops.sp_GestisciIndisponibilitaArticolo @run_id;

-- Reinvio di un fallimento già risolto e di un esaurimento ancora aperto.
EXEC ops.sp_GestisciEccezioneConsegna @run_id, N'fail_p-660995_273';
EXEC ops.sp_GestisciIndisponibilitaArticolo @run_id, N'out_of_stock_i-886960';

IF EXISTS (SELECT * FROM ops.eccezioni_consegna WHERE run_id = @run_id EXCEPT SELECT * FROM #prima_consegne)
OR EXISTS (SELECT * FROM #prima_consegne EXCEPT SELECT * FROM ops.eccezioni_consegna WHERE run_id = @run_id)
OR EXISTS (SELECT * FROM ops.indisponibilita_articoli WHERE run_id = @run_id EXCEPT SELECT * FROM #prima_scorte)
OR EXISTS (SELECT * FROM #prima_scorte EXCEPT SELECT * FROM ops.indisponibilita_articoli WHERE run_id = @run_id)
    THROW 51001, 'Il ricalcolo o il reinvio ha cambiato i risultati del replay.', 1;

IF (SELECT COUNT(*) FROM #prima_consegne) <> 191
OR (SELECT SUM(numero_tentativi) FROM #prima_consegne) <> 273
OR EXISTS (SELECT 1 FROM #prima_consegne WHERE stato = 'APERTA')
OR (SELECT COUNT(*) FROM #prima_scorte) <> 1433
OR (SELECT COUNT(*) FROM #prima_scorte WHERE stato = 'INDISPONIBILE') <> 8
OR (SELECT COUNT(*) FROM #prima_scorte WHERE stato = 'RIORDINATO') <> 38
OR (SELECT COUNT(*) FROM #prima_scorte WHERE stato = 'PRELEVATO') <> 1387
    THROW 51002, 'Conteggi OPS discordanti rispetto alla demo.', 1;

ROLLBACK;

SELECT stato, COUNT(*) AS episodi, SUM(numero_tentativi) AS tentativi
FROM ops.eccezioni_consegna WHERE run_id = @run_id GROUP BY stato;

SELECT stato, COUNT(*) AS episodi
FROM ops.indisponibilita_articoli WHERE run_id = @run_id GROUP BY stato;
