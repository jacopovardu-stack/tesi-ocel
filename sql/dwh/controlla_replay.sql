-- Controllo preliminare in sola lettura. Hop ha già validato il formato di RUN_ID.
-- La connessione deve raggiungere il DWH locale via TCP prima di riconciliare gli ordini.
SET NOCOUNT ON;
IF DB_NAME() <> 'LOGISTICS_DWH' OR CONNECTIONPROPERTY('net_transport') <> 'TCP'
    THROW 51100, 'Controllare database e trasporto JDBC.', 1;
-- La preparazione è separata dal caricamento. Segnalare subito un setup mancante.
IF OBJECT_ID(N'batch.CalcolaConsuntivo', N'P') IS NULL
   OR OBJECT_ID(N'dwh.FactOrdini', N'U') IS NULL
   OR OBJECT_ID(N'dwh.verifiche_ordini', N'U') IS NULL
    THROW 51121, 'Eseguire inizializza_dwh e verificare i permessi.', 1;
DECLARE @run bigint=${RUN_ID};

-- Una prova interrotta o priva di acquisizione RAW non offre una storia completa
-- per ricostruire cliente, inserimento, conferma e pagamento.
IF NOT EXISTS (
    SELECT 1 FROM replay.esecuzioni_distribuite r
    JOIN replay.configurazioni c ON r.run_id=c.run_id
    WHERE r.run_id=@run AND r.stato='completata' AND c.usa_raw=1
) THROW 51101, 'Serve un replay RAW completato con metadati.', 1;
IF NOT EXISTS (SELECT 1 FROM raw.eventi WHERE run_id=@run)
    THROW 51102, 'RAW vuoto.', 1;

-- Ogni evento dei lotti deve esistere nel RAW dello stesso replay.
-- Il controllo è unidirezionale perché il RAW include anche il precaricamento.
-- La coerenza dei valori per ordine si verifica durante il caricamento.
IF EXISTS (
    SELECT evento FROM replay.eventi_micro_batch WHERE run_id=@run
    EXCEPT SELECT event_id FROM raw.eventi WHERE run_id=@run
) THROW 51103, 'Eventi micro-batch assenti dal RAW.', 1;
