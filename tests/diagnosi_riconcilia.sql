-- SSMS locale. Eseguire il file intero prima e dopo il benchmark.
-- La prima esecuzione avvia la raccolta, la seconda legge e rimuove la sessione.
USE LOGISTICS_DWH;
SET NOCOUNT ON;
IF NOT EXISTS (SELECT 1 FROM sys.server_event_sessions WHERE name=N'OCEL_Attese_JDBC')
BEGIN
    -- Come nella prima acquisizione riuscita, filtrare il testo solo in lettura.
    CREATE EVENT SESSION OCEL_Attese_JDBC ON SERVER
    ADD EVENT sqlserver.sql_batch_completed(
        ACTION(sqlserver.session_id,sqlserver.client_app_name)
        WHERE (sqlserver.database_name=N'LOGISTICS_DWH')),
    ADD EVENT sqlserver.rpc_completed(
        ACTION(sqlserver.session_id,sqlserver.client_app_name)
        WHERE (sqlserver.database_name=N'LOGISTICS_DWH')),
    ADD EVENT sqlos.wait_info(
        ACTION(sqlserver.session_id)
        WHERE (opcode=1 AND duration>=10 AND sqlserver.database_name=N'LOGISTICS_DWH')),
    ADD EVENT sqlos.wait_info_external(
        ACTION(sqlserver.session_id)
        WHERE (opcode=1 AND duration>=10 AND sqlserver.database_name=N'LOGISTICS_DWH'))
    ADD TARGET package0.ring_buffer(SET max_memory=1024)
    WITH (MAX_DISPATCH_LATENCY=1 SECONDS, STARTUP_STATE=OFF);
END;

IF NOT EXISTS (SELECT 1 FROM sys.dm_xe_sessions WHERE name=N'OCEL_Attese_JDBC')
BEGIN
    ALTER EVENT SESSION OCEL_Attese_JDBC ON SERVER STATE=START;
    SELECT s.name AS sessione_attiva, t.target_name AS destinazione
    FROM sys.dm_xe_sessions s JOIN sys.dm_xe_session_targets t
      ON t.event_session_address=s.address
    WHERE s.name=N'OCEL_Attese_JDBC' AND t.target_name=N'ring_buffer';
    RETURN;
END;

-- Copiare il buffer prima dello stop. Controllare eventuali perdite.
WAITFOR DELAY '00:00:02';
DECLARE @xml xml, @persi bigint;
SELECT @xml=CONVERT(xml,t.target_data), @persi=s.dropped_event_count
FROM sys.dm_xe_sessions s JOIN sys.dm_xe_session_targets t ON t.event_session_address=s.address
WHERE s.name=N'OCEL_Attese_JDBC' AND t.target_name=N'ring_buffer';
IF @xml IS NULL THROW 51127, 'Buffer non disponibile.', 1;

DECLARE @eventi TABLE (evento varchar(50), spid int, fine datetimeoffset(7),
    durata bigint, cpu bigint, attesa nvarchar(128), app nvarchar(256), riconcilia bit);
INSERT @eventi
SELECT x.value('@name','varchar(50)'),
       x.value('(action[@name="session_id"]/value)[1]','int'),
       x.value('@timestamp','datetimeoffset(7)'),
       x.value('(data[@name="duration"]/value)[1]','bigint'),
       x.value('(data[@name="cpu_time"]/value)[1]','bigint'),
       x.value('(data[@name="wait_type"]/text)[1]','nvarchar(128)'),
       x.value('(action[@name="client_app_name"]/value)[1]','nvarchar(256)'),
       CASE WHEN x.value('(data[@name="batch_text"]/value)[1]','nvarchar(max)') LIKE '%INTO #attesi%'
              OR x.value('(data[@name="statement"]/value)[1]','nvarchar(max)') LIKE '%INTO #attesi%'
            THEN 1 ELSE 0 END
FROM @xml.nodes('/RingBufferTarget/event') AS e(x);

-- Il batch usa microsecondi, le attese millisecondi. Associare per SPID
-- e istante di fine attesa. I worker paralleli possono attendere insieme.
;WITH batch AS (
    SELECT ROW_NUMBER() OVER (ORDER BY fine) AS prova, *
    FROM @eventi WHERE riconcilia=1 AND app LIKE '%JDBC%'
)
SELECT b.prova,b.spid,b.fine AS fine_utc,b.durata/1000.0 AS sql_ms,b.cpu/1000.0 AS cpu_ms,
       a.attesa,COUNT(a.evento) AS occorrenze,MAX(a.durata) AS max_ms,SUM(a.durata) AS somma_worker_ms
FROM batch b LEFT JOIN @eventi a ON a.spid=b.spid AND a.evento LIKE 'wait_info%'
    AND a.fine BETWEEN DATEADD(microsecond,-CONVERT(int,b.durata),b.fine) AND b.fine
GROUP BY b.prova,b.spid,b.fine,b.durata,b.cpu,a.attesa
ORDER BY b.prova,max_ms DESC;

SELECT COUNT(*) AS batch_acquisiti,@persi AS eventi_persi,
    @xml.value('(/RingBufferTarget/@truncated)[1]','int') AS xml_troncato,
    @xml.value('(/RingBufferTarget/@droppedCount)[1]','bigint') AS scarti_buffer
FROM @eventi WHERE riconcilia=1 AND app LIKE '%JDBC%';

-- Distingue un buffer vuoto da un filtro che non trova il comando atteso.
SELECT evento,app,COUNT(*) AS ricevuti,SUM(CONVERT(int,riconcilia)) AS con_frammento
FROM @eventi GROUP BY evento,app ORDER BY evento,app;

ALTER EVENT SESSION OCEL_Attese_JDBC ON SERVER STATE=STOP;
DROP EVENT SESSION OCEL_Attese_JDBC ON SERVER;
