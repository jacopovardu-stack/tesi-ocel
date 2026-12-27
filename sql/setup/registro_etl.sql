-- Eseguire in SSMS dopo il primo replay. Lo script conserva la cronologia.
USE [LOGISTICS_DWH];
GO
IF SCHEMA_ID(N'etl') IS NULL EXEC(N'CREATE SCHEMA etl');
GO

-- Il canale identifica un singolo avvio di Hop, anche a parità di replay.
-- Un parametro errato deve poter essere registrato senza inventare un replay.
IF OBJECT_ID(N'etl.esecuzioni', N'U') IS NULL
CREATE TABLE etl.esecuzioni (
    id_esecuzione bigint IDENTITY PRIMARY KEY,
    log_channel_id varchar(128) NOT NULL UNIQUE,
    workflow nvarchar(255) NOT NULL,
    run_richiesto nvarchar(128) NULL,
    run_id bigint NULL REFERENCES replay.esecuzioni_distribuite(run_id),
    tipo_caricamento varchar(16) NULL,
    inizio_utc datetime2(3) NOT NULL,
    fine_utc datetime2(3) NULL,
    durata_ms AS DATEDIFF_BIG(millisecond, inizio_utc, fine_utc),
    stato varchar(16) NOT NULL,
    stato_hop nvarchar(128) NULL,
    numero_errori bigint NOT NULL,
    CHECK (stato IN ('IN_CORSO','COMPLETATO','ERRORE','INTERROTTO')),
    CHECK (tipo_caricamento IN ('PRIMO_CARICO','RIESECUZIONE'))
);

-- Il numero indica l'ordine osservato da Hop. La chiave tecnica della singola
-- azione evita duplicati se la pipeline riceve due volte la stessa notifica.
IF OBJECT_ID(N'etl.dettaglio_esecuzioni', N'U') IS NULL
CREATE TABLE etl.dettaglio_esecuzioni (
    id_dettaglio bigint IDENTITY PRIMARY KEY,
    id_esecuzione bigint NOT NULL REFERENCES etl.esecuzioni(id_esecuzione),
    action_log_channel_id varchar(128) NOT NULL,
    numero_azione bigint NOT NULL,
    nome_azione nvarchar(255) NOT NULL,
    durata_ms bigint NULL,
    esito varchar(10) NOT NULL,
    numero_errori bigint NOT NULL,
    messaggio_errore nvarchar(2000) NULL,
    UNIQUE (id_esecuzione, action_log_channel_id)
);
GO

-- Parametri posizionali di registro_etl.hpl. Hop converte le date in UTC
-- prima del binding JDBC. Il testo ricevuto non viene mai eseguito come SQL.
CREATE OR ALTER PROCEDURE etl.RegistraAzione
    @fase varchar(10), @canale varchar(128), @workflow nvarchar(255),
    @richiesto nvarchar(max), @inizio datetime2(3), @fine datetime2(3),
    @errori bigint, @stato_hop nvarchar(128), @canale_azione varchar(128),
    @numero bigint, @azione nvarchar(255), @risultato varchar(10),
    @durata bigint, @errori_azione bigint, @testo nvarchar(max)
AS
BEGIN
    SET NOCOUNT ON;
    SET XACT_ABORT ON;
    DECLARE @id bigint, @run bigint, @tipo varchar(16), @esito varchar(10);

    BEGIN TRANSACTION;
    SELECT @id=id_esecuzione FROM etl.esecuzioni WITH (UPDLOCK,HOLDLOCK)
    WHERE log_channel_id=@canale;

    IF @id IS NULL
    BEGIN
        -- La notifica iniziale precede Valida ID. Si applica lo stesso vincolo
        -- anche qui, prima di associare il parametro a un replay esistente.
        IF DATALENGTH(@richiesto) BETWEEN 2 AND 36
           AND @richiesto COLLATE Latin1_General_100_BIN2 NOT LIKE N'%[^0-9]%'
           AND LEFT(@richiesto,1) <> N'0'
           AND DATALENGTH(@richiesto)=2*LEN(@richiesto)
            SELECT @run=run_id FROM replay.esecuzioni_distribuite
            WHERE run_id=TRY_CONVERT(bigint,@richiesto);

        -- Fotografia all'avvio, prima che il workflow possa pubblicare.
        -- Al primo utilizzo Prepara DWH potrebbe non aver ancora creato la fact.
        -- Se manca la notifica iniziale il tipo rimane sconosciuto.
        IF @fase='start' AND @run IS NOT NULL AND @workflow=N'carica_ordini'
        BEGIN
            SET @tipo='PRIMO_CARICO';
            IF OBJECT_ID(N'dwh.FactOrdini',N'U') IS NOT NULL
                IF EXISTS (SELECT 1 FROM dwh.FactOrdini WHERE run_id=@run)
                    SET @tipo='RIESECUZIONE';
        END;

        INSERT etl.esecuzioni (log_channel_id,workflow,run_richiesto,run_id,
            tipo_caricamento,inizio_utc,stato,stato_hop,numero_errori)
        VALUES (@canale,@workflow,LEFT(@richiesto,128),@run,@tipo,@inizio,
            'IN_CORSO',@stato_hop,0);
        SET @id=SCOPE_IDENTITY();
    END;

    -- Alla fine Hop ripete i dati del workflow per ciascuna azione.
    -- Il conteggio globale non è la somma dei contatori delle azioni.
    IF @fase='end'
    BEGIN
        UPDATE etl.esecuzioni
        SET fine_utc=@fine, numero_errori=COALESCE(@errori,0), stato_hop=@stato_hop,
            stato=CASE WHEN @errori>0 THEN 'ERRORE'
                       WHEN @stato_hop=N'Finished' THEN 'COMPLETATO'
                       ELSE 'INTERROTTO' END
        WHERE id_esecuzione=@id AND fine_utc IS NULL;

        IF @canale_azione IS NOT NULL AND NOT EXISTS (
            SELECT 1 FROM etl.dettaglio_esecuzioni
            WHERE id_esecuzione=@id AND action_log_channel_id=@canale_azione
        )
        BEGIN
            -- Valida ID può restituire falso anche con zero errori tecnici.
            SET @esito=CASE WHEN @risultato IN ('Y','1','true')
                            AND COALESCE(@errori_azione,0)=0 THEN 'OK' ELSE 'ERRORE' END;
            INSERT etl.dettaglio_esecuzioni (id_esecuzione,action_log_channel_id,
                numero_azione,nome_azione,durata_ms,esito,numero_errori,messaggio_errore)
            VALUES (@id,@canale_azione,@numero,@azione,@durata,@esito,COALESCE(@errori_azione,0),
                CASE WHEN @esito='ERRORE' THEN
                    CASE WHEN @azione=N'Valida ID' THEN N'RUN_ID non valido. Usare da 1 a 18 cifre senza zero iniziale.'
                         ELSE LEFT(NULLIF(@testo,N''),2000) END
                END);
        END;
    END;
    COMMIT;
END;
GO
