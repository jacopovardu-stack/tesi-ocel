USE LOGISTICS_DWH;
GO
IF SCHEMA_ID(N'ops') IS NULL EXEC(N'CREATE SCHEMA ops');
GO

-- Ricerca degli eventi di un oggetto e dell'ordine di un articolo.
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'raw.eventi_oggetti')
               AND name = N'IX_eventi_per_oggetto')
    CREATE INDEX IX_eventi_per_oggetto ON raw.eventi_oggetti(run_id, qualifier, object_id, event_id);
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'raw.relazioni_oggetti')
               AND name = N'IX_relazioni_per_destinazione')
    CREATE INDEX IX_relazioni_per_destinazione ON raw.relazioni_oggetti(run_id, qualifier, target_id, source_id);
GO

IF OBJECT_ID(N'ops.eccezioni_consegna', N'U') IS NULL
CREATE TABLE ops.eccezioni_consegna (
    id_eccezione bigint IDENTITY PRIMARY KEY,
    run_id bigint NOT NULL,
    package_id nvarchar(128) COLLATE Latin1_General_100_BIN2 NOT NULL,
    evento_apertura nvarchar(128) COLLATE Latin1_General_100_BIN2 NOT NULL,
    evento_chiusura nvarchar(128) COLLATE Latin1_General_100_BIN2 NULL,
    numero_tentativi int NOT NULL CHECK (numero_tentativi > 0),
    data_apertura datetimeoffset(0) NOT NULL,
    data_ultimo_tentativo datetimeoffset(0) NOT NULL,
    data_chiusura datetimeoffset(0) NULL,
    stato AS (CASE WHEN data_chiusura IS NULL THEN 'APERTA' ELSE 'RISOLTA' END),
    data_inserimento datetime2(7) NOT NULL DEFAULT SYSUTCDATETIME(),
    data_aggiornamento datetime2(7) NOT NULL DEFAULT SYSUTCDATETIME(),
    UNIQUE (run_id, package_id, evento_apertura),
    FOREIGN KEY (run_id, evento_apertura) REFERENCES raw.eventi(run_id, event_id),
    FOREIGN KEY (run_id, evento_chiusura) REFERENCES raw.eventi(run_id, event_id),
    CHECK (data_apertura <= data_ultimo_tentativo AND data_ultimo_tentativo <= data_chiusura)
);
GO

IF OBJECT_ID(N'ops.indisponibilita_articoli', N'U') IS NULL
CREATE TABLE ops.indisponibilita_articoli (
    id_indisponibilita bigint IDENTITY PRIMARY KEY,
    run_id bigint NOT NULL,
    item_id nvarchar(128) COLLATE Latin1_General_100_BIN2 NOT NULL,
    product_id nvarchar(128) COLLATE Latin1_General_100_BIN2 NOT NULL,
    order_id nvarchar(128) COLLATE Latin1_General_100_BIN2 NOT NULL,
    evento_apertura nvarchar(128) COLLATE Latin1_General_100_BIN2 NOT NULL,
    evento_riordino nvarchar(128) COLLATE Latin1_General_100_BIN2 NULL,
    evento_chiusura nvarchar(128) COLLATE Latin1_General_100_BIN2 NULL,
    data_indisponibilita datetimeoffset(0) NOT NULL,
    data_riordino datetimeoffset(0) NULL,
    data_prelievo datetimeoffset(0) NULL,
    stato AS (CASE WHEN data_prelievo IS NOT NULL THEN 'PRELEVATO'
                   WHEN data_riordino IS NOT NULL THEN 'RIORDINATO'
                   ELSE 'INDISPONIBILE' END),
    data_inserimento datetime2(7) NOT NULL DEFAULT SYSUTCDATETIME(),
    data_aggiornamento datetime2(7) NOT NULL DEFAULT SYSUTCDATETIME(),
    UNIQUE (run_id, item_id, evento_apertura),
    FOREIGN KEY (run_id, evento_apertura) REFERENCES raw.eventi(run_id, event_id),
    FOREIGN KEY (run_id, evento_riordino) REFERENCES raw.eventi(run_id, event_id),
    FOREIGN KEY (run_id, evento_chiusura) REFERENCES raw.eventi(run_id, event_id),
    CHECK (data_indisponibilita <= data_riordino AND data_riordino <= data_prelievo
           AND data_indisponibilita <= data_prelievo)
);
GO

-- Il chiamante passa un evento del RAW già confermato oppure l'intero run.
-- Si ricostruiscono gli episodi in ordine di broker, anche dopo un reinvio.
CREATE OR ALTER PROCEDURE ops.sp_GestisciEccezioneConsegna
    @run_id bigint, @event_id nvarchar(128) = NULL
AS
BEGIN
    SET NOCOUNT ON;
    SET XACT_ABORT ON;
    BEGIN TRANSACTION;

    -- Il filtro individua i colli interessati. Per contare i tentativi serve poi tutta la loro storia nel run.
    ;WITH colli AS (
        SELECT DISTINCT object_id
        FROM raw.eventi_oggetti
        WHERE run_id = @run_id AND qualifier = 'shipped package'
          AND (@event_id IS NULL OR event_id = @event_id)
    ), sequenza AS (
        SELECT r.object_id, e.event_type, e.broker_position,
               SUM(CASE WHEN e.event_type = 'package delivered' THEN 1 ELSE 0 END)
               OVER (PARTITION BY r.object_id ORDER BY e.broker_position
                     ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS precedenti
        FROM raw.eventi e
        JOIN raw.eventi_oggetti r ON r.run_id = e.run_id AND r.event_id = e.event_id
        JOIN colli c ON c.object_id = r.object_id
        WHERE e.run_id = @run_id AND r.qualifier = 'shipped package'
          AND e.event_type IN ('failed delivery', 'package delivered')
    ), episodi AS (
        SELECT object_id, MIN(broker_position) AS apertura,
               MAX(CASE WHEN event_type = 'failed delivery' THEN broker_position END) AS ultimo,
               MAX(CASE WHEN event_type = 'package delivered' THEN broker_position END) AS chiusura,
               COUNT(CASE WHEN event_type = 'failed delivery' THEN 1 END) AS tentativi
        FROM sequenza
        GROUP BY object_id, COALESCE(precedenti, 0)
        HAVING COUNT(CASE WHEN event_type = 'failed delivery' THEN 1 END) > 0
    )
    SELECT s.object_id AS collo, a.event_id AS apertura, c.event_id AS chiusura,
           s.tentativi, a.event_time AS inizio, u.event_time AS ultimo, c.event_time AS fine
    INTO #consegne
    FROM episodi s
    JOIN raw.eventi a ON a.run_id = @run_id AND a.broker_position = s.apertura
    JOIN raw.eventi u ON u.run_id = @run_id AND u.broker_position = s.ultimo
    LEFT JOIN raw.eventi c ON c.run_id = @run_id AND c.broker_position = s.chiusura;

    -- Ricalcolare il totale evita di contare due volte un tentativo durante il recupero.
    UPDATE o SET numero_tentativi = s.tentativi, data_ultimo_tentativo = s.ultimo,
                 evento_chiusura = s.chiusura, data_chiusura = s.fine,
                 data_aggiornamento = SYSUTCDATETIME()
    FROM ops.eccezioni_consegna o
    JOIN #consegne s ON s.collo = o.package_id AND s.apertura = o.evento_apertura
    WHERE o.run_id = @run_id AND (o.numero_tentativi <> s.tentativi
          OR o.evento_chiusura IS DISTINCT FROM s.chiusura);

    INSERT INTO ops.eccezioni_consegna
        (run_id, package_id, evento_apertura, evento_chiusura, numero_tentativi,
         data_apertura, data_ultimo_tentativo, data_chiusura)
    SELECT @run_id, collo, apertura, chiusura, tentativi, inizio, ultimo, fine
    FROM #consegne s
    WHERE NOT EXISTS (
        SELECT 1 FROM ops.eccezioni_consegna o WITH (UPDLOCK, HOLDLOCK)
        WHERE o.run_id = @run_id AND o.package_id = s.collo AND o.evento_apertura = s.apertura
    );
    COMMIT;
END;
GO

CREATE OR ALTER PROCEDURE ops.sp_GestisciIndisponibilitaArticolo
    @run_id bigint, @event_id nvarchar(128) = NULL
AS
BEGIN
    SET NOCOUNT ON;
    SET XACT_ABORT ON;
    BEGIN TRANSACTION;

    -- Il riordino documenta la richiesta. Solo il prelievo conferma che l’articolo è tornato disponibile.
    ;WITH articoli AS (
        SELECT DISTINCT object_id
        FROM raw.eventi_oggetti
        WHERE run_id = @run_id AND qualifier = 'item'
          AND (@event_id IS NULL OR event_id = @event_id)
    ), sequenza AS (
        SELECT r.object_id, e.event_type, e.broker_position,
               SUM(CASE WHEN e.event_type = 'pick item' THEN 1 ELSE 0 END)
               OVER (PARTITION BY r.object_id ORDER BY e.broker_position
                     ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS precedenti
        FROM raw.eventi e
        JOIN raw.eventi_oggetti r ON r.run_id = e.run_id AND r.event_id = e.event_id
        JOIN articoli i ON i.object_id = r.object_id
        WHERE e.run_id = @run_id AND r.qualifier = 'item'
          AND e.event_type IN ('item out of stock', 'reorder item', 'pick item')
    ), episodi AS (
        SELECT object_id,
               MIN(CASE WHEN event_type = 'item out of stock' THEN broker_position END) AS apertura,
               MIN(CASE WHEN event_type = 'reorder item' THEN broker_position END) AS riordino,
               MAX(CASE WHEN event_type = 'pick item' THEN broker_position END) AS chiusura
        FROM sequenza
        GROUP BY object_id, COALESCE(precedenti, 0)
        HAVING COUNT(CASE WHEN event_type = 'item out of stock' THEN 1 END) > 0
    )
    SELECT s.object_id AS articolo, p.object_id AS prodotto, l.source_id AS ordine,
           a.event_id AS apertura, r.event_id AS riordino, c.event_id AS chiusura,
           a.event_time AS inizio, r.event_time AS richiesto, c.event_time AS fine
    INTO #scorte
    FROM episodi s
    JOIN raw.eventi a ON a.run_id = @run_id AND a.broker_position = s.apertura
    JOIN raw.eventi_oggetti p ON p.run_id = a.run_id AND p.event_id = a.event_id AND p.qualifier = 'product'
    JOIN raw.relazioni_oggetti l ON l.run_id = @run_id AND l.target_id = s.object_id AND l.qualifier = 'comprises'
    LEFT JOIN raw.eventi r ON r.run_id = @run_id AND r.broker_position = s.riordino AND s.riordino > s.apertura
    LEFT JOIN raw.eventi c ON c.run_id = @run_id AND c.broker_position = s.chiusura;

    UPDATE o SET evento_riordino = s.riordino, data_riordino = s.richiesto,
                 evento_chiusura = s.chiusura, data_prelievo = s.fine,
                 data_aggiornamento = SYSUTCDATETIME()
    FROM ops.indisponibilita_articoli o
    JOIN #scorte s ON s.articolo = o.item_id AND s.apertura = o.evento_apertura
    WHERE o.run_id = @run_id AND (o.evento_riordino IS DISTINCT FROM s.riordino
          OR o.evento_chiusura IS DISTINCT FROM s.chiusura);

    INSERT INTO ops.indisponibilita_articoli
        (run_id, item_id, product_id, order_id, evento_apertura, evento_riordino,
         evento_chiusura, data_indisponibilita, data_riordino, data_prelievo)
    SELECT @run_id, articolo, prodotto, ordine, apertura, riordino, chiusura, inizio, richiesto, fine
    FROM #scorte s
    WHERE NOT EXISTS (
        SELECT 1 FROM ops.indisponibilita_articoli o WITH (UPDLOCK, HOLDLOCK)
        WHERE o.run_id = @run_id AND o.item_id = s.articolo AND o.evento_apertura = s.apertura
    );
    COMMIT;
END;
GO

CREATE OR ALTER VIEW ops.vw_EccezioniConsegnaAperte AS
SELECT e.run_id, e.id_eccezione, e.package_id, e.numero_tentativi, e.data_apertura,
       e.data_ultimo_tentativo, COUNT(DISTINCT o.source_id) AS ordini_coinvolti
FROM ops.eccezioni_consegna e
LEFT JOIN raw.relazioni_oggetti c ON c.run_id = e.run_id AND c.source_id = e.package_id AND c.qualifier = 'contains'
LEFT JOIN raw.relazioni_oggetti o ON o.run_id = c.run_id AND o.target_id = c.target_id AND o.qualifier = 'comprises'
WHERE e.data_chiusura IS NULL
GROUP BY e.run_id, e.id_eccezione, e.package_id, e.numero_tentativi, e.data_apertura, e.data_ultimo_tentativo;
GO

CREATE OR ALTER VIEW ops.vw_IndisponibilitaArticoliAperte AS
SELECT run_id, id_indisponibilita, item_id, product_id, order_id, stato, data_indisponibilita, data_riordino
FROM ops.indisponibilita_articoli
WHERE data_prelievo IS NULL;
GO
