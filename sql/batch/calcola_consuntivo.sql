-- Hop e il comando autonomo richiamano questo calcolo nella transazione del chiamante.
-- Solo OCEL_SOURCE alimenta il consuntivo. NULL estende il taglio all'intero log.
CREATE OR ALTER PROCEDURE batch.CalcolaConsuntivo
    @fino_a_utc datetimeoffset(6),
    @id bigint OUTPUT
AS
BEGIN
    SET NOCOUNT ON;
    SET XACT_ABORT ON;

    DECLARE @avvio datetime2(7) = SYSUTCDATETIME();

    INSERT INTO batch.esecuzioni_consuntivo (avvio_utc, fino_a_utc)
    VALUES (@avvio, @fino_a_utc);
    SET @id = SCOPE_IDENTITY();

    -- L'evento di inserimento definisce la popolazione degli ordini al taglio.
    WITH ordini AS (
        SELECT e.ocel_id AS evento, r.ocel_object_id AS ordine, e.ocel_time AS inserimento_utc
        FROM OCEL_SOURCE.dbo.event_placeorder e
        JOIN OCEL_SOURCE.dbo.event_object r ON r.ocel_event_id = e.ocel_id AND r.ocel_qualifier = 'order'
        WHERE @fino_a_utc IS NULL OR e.ocel_time < @fino_a_utc
    ),
    -- Il ruolo creates identifica il collo e il ruolo item ne identifica il contenuto.
    articoli_nei_colli AS (
        SELECT c.ocel_object_id AS collo, a.ocel_object_id AS articolo
        FROM OCEL_SOURCE.dbo.event_createpackage e
        JOIN OCEL_SOURCE.dbo.event_object c ON c.ocel_event_id = e.ocel_id AND c.ocel_qualifier = 'creates'
        JOIN OCEL_SOURCE.dbo.event_object a ON a.ocel_event_id = e.ocel_id AND a.ocel_qualifier = 'item'
        WHERE @fino_a_utc IS NULL OR e.ocel_time < @fino_a_utc
    ),
    -- Il LEFT JOIN mantiene anche gli articoli che attendono ancora un collo.
    legami AS (
        SELECT o.ordine, a.ocel_object_id AS articolo, c.collo
        FROM ordini o
        JOIN OCEL_SOURCE.dbo.event_object a ON a.ocel_event_id = o.evento AND a.ocel_qualifier = 'item'
        LEFT JOIN articoli_nei_colli c ON c.articolo = a.ocel_object_id
    ),
    -- La prima consegna determina la disponibilità dell'articolo. L'ultima
    -- serve per stabilire se un tentativo fallito risulta ancora aperto.
    consegne AS (
        SELECT r.ocel_object_id AS collo, MIN(e.ocel_time) AS prima_consegna, MAX(e.ocel_time) AS ultima_consegna
        FROM OCEL_SOURCE.dbo.event_packagedelivered e
        JOIN OCEL_SOURCE.dbo.event_object r ON r.ocel_event_id = e.ocel_id AND r.ocel_qualifier = 'shipped package'
        WHERE @fino_a_utc IS NULL OR e.ocel_time < @fino_a_utc
        GROUP BY r.ocel_object_id
    ),
    fallimenti AS (
        SELECT r.ocel_object_id AS collo, COUNT(*) AS tentativi, MAX(e.ocel_time) AS ultimo_fallimento
        FROM OCEL_SOURCE.dbo.event_faileddelivery e
        JOIN OCEL_SOURCE.dbo.event_object r ON r.ocel_event_id = e.ocel_id AND r.ocel_qualifier = 'shipped package'
        WHERE @fino_a_utc IS NULL OR e.ocel_time < @fino_a_utc
        GROUP BY r.ocel_object_id
    ),
    -- Si aggrega prima per articolo per non duplicare i conteggi in presenza
    -- di più legami. La consegna completa richiede una data per tutti gli articoli.
    esiti_articoli AS (
        SELECT l.ordine, l.articolo, MIN(c.prima_consegna) AS consegna
        FROM legami l
        LEFT JOIN consegne c ON c.collo = l.collo
        GROUP BY l.ordine, l.articolo
    ),
    consegne_ordini AS (
        SELECT ordine, COUNT(*) AS previsti, COUNT(consegna) AS consegnati,
               MIN(consegna) AS prima_consegna,
               CASE WHEN COUNT(*) = COUNT(consegna) THEN MAX(consegna) END AS consegna_completa
        FROM esiti_articoli
        GROUP BY ordine
    ),
    -- Ogni collo conta una sola volta per ordine, anche quando contiene più
    -- articoli dello stesso ordine. Un collo condiviso contribuisce a ciascun ordine.
    colli_ordini AS (
        SELECT DISTINCT ordine, collo
        FROM legami
        WHERE collo IS NOT NULL
    ),
    -- Un fallimento resta aperto se manca una consegna o se l'ultimo fallimento
    -- è successivo all'ultima consegna del collo.
    esiti_colli AS (
        SELECT p.ordine, COUNT(*) AS colli, SUM(COALESCE(f.tentativi, 0)) AS tentativi_falliti,
               SUM(CASE WHEN f.ultimo_fallimento IS NOT NULL
                         AND (c.ultima_consegna IS NULL OR f.ultimo_fallimento > c.ultima_consegna)
                        THEN 1 ELSE 0 END) AS eccezioni_aperte
        FROM colli_ordini p
        LEFT JOIN consegne c ON c.collo = p.collo
        LEFT JOIN fallimenti f ON f.collo = p.collo
        GROUP BY p.ordine
    )
    INSERT INTO batch.consuntivo_ordini (
        id_consuntivo, ordine, inserimento_utc, articoli_previsti, articoli_consegnati,
        colli, prima_consegna_utc, consegna_completa_utc, tentativi_falliti,
        eccezioni_aperte, tempo_consegna_completa_s
    )
    SELECT @id, o.ordine, o.inserimento_utc,
           a.previsti AS articoli_previsti, a.consegnati AS articoli_consegnati,
           COALESCE(c.colli, 0) AS colli,
           a.prima_consegna AS prima_consegna_utc, a.consegna_completa AS consegna_completa_utc,
           COALESCE(c.tentativi_falliti, 0) AS tentativi_falliti,
           COALESCE(c.eccezioni_aperte, 0) AS eccezioni_aperte,
           DATEDIFF_BIG(SECOND, o.inserimento_utc, a.consegna_completa) AS tempo_consegna_completa_s
    FROM ordini o
    LEFT JOIN consegne_ordini a ON a.ordine = o.ordine
    LEFT JOIN esiti_colli c ON c.ordine = o.ordine;

    -- Leggere subito @@ROWCOUNT per registrare il numero di ordini appena inseriti.
    -- calcolo_ms misura il tempo del calcolo batch e non la latenza del replay.
    DECLARE @ordini int = @@ROWCOUNT;
    UPDATE batch.esecuzioni_consuntivo
    SET ordini = @ordini, calcolo_ms = DATEDIFF_BIG(MICROSECOND, @avvio, SYSUTCDATETIME()) / 1000.0
    WHERE id_consuntivo = @id;
END;
