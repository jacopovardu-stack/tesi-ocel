-- Riconciliazione per finestra e pubblicazione dello stato finale.
-- Hop esegue tutto il file come un unico batch JDBC. Le tabelle temporanee
-- rimangono nella stessa sessione e le scritture sono confermate insieme.
-- Un errore prima del commit annulla anche i nuovi consuntivi di questa azione.
SET NOCOUNT ON;
SET XACT_ABORT ON;
DECLARE @run bigint=${RUN_ID}, @inizio datetimeoffset(6), @fine datetimeoffset(6),
        @fattore bigint, @ns bigint, @fino_a_utc datetimeoffset(6), @batch bigint;
BEGIN TRY
BEGIN TRANSACTION;

-- Il blocco sulla prova serializza due caricamenti concorrenti dello stesso run.
-- Il calcolo temporale seguente è previsto per il replay a fattore 60.
SELECT @inizio=r.inizio_log_utc,@fine=r.fine_log_utc,@fattore=r.fattore_replay
FROM replay.esecuzioni_distribuite r WITH (UPDLOCK,HOLDLOCK)
JOIN replay.configurazioni c ON c.run_id=r.run_id
WHERE r.run_id=@run AND r.stato='completata' AND c.usa_raw=1;
IF @fine IS NULL OR @fattore<>60 THROW 51105, 'Replay non valido o fattore diverso da 60.', 1;

-- #attesi replica solo le colonne scrivibili di FactOrdini, senza dati.
-- #taglio contiene la chiusura corrente nel tempo del replay e nel tempo storico.
SELECT TOP (0) run_id,ordine,cliente,fino_a_utc,inserimento_utc,conferma_utc,
    pagamento_utc,prima_consegna_utc,consegna_completa_utc,articoli_previsti,
    articoli_consegnati,colli,tentativi_falliti,eccezioni_aperte
INTO #attesi FROM dwh.FactOrdini;
CREATE TABLE #taglio (chiusura_ns bigint, fine_log_utc datetimeoffset(6));

-- Si scorre una finestra alla volta in ordine cronologico. La chiusura zero
-- è la fotografia iniziale e concorre agli stati delle finestre successive.
DECLARE finestre CURSOR LOCAL FAST_FORWARD FOR
    SELECT chiusura_ns FROM replay.finestre_micro_batch WHERE run_id=@run AND chiusura_ns>0 ORDER BY chiusura_ns;
OPEN finestre;
FETCH NEXT FROM finestre INTO @ns;
WHILE @@FETCH_STATUS=0
BEGIN
    -- Conversione dei nanosecondi simulati in secondi storici per chiusure a secondi interi.
    -- La velocità del produttore incide sul tempo reale di attesa, non sul taglio UTC.
    SET @fino_a_utc=DATEADD(second,CONVERT(int,(@ns*@fattore+500)/1000000000),@inizio);
    IF @fino_a_utc>@fine THROW 51106, 'Chiusura oltre la fine del replay.', 1;
    DELETE FROM #attesi;
    DELETE FROM #taglio;
    INSERT INTO #taglio VALUES (@ns,@fino_a_utc);
-- Stato al taglio esclusivo della finestra. Anche gli ordini del precaricamento
-- rimasti invariati dopo l'inizio devono comparire nel risultato.
WITH prova AS (
    SELECT r.run_id, t.fine_log_utc, t.chiusura_ns
    FROM replay.esecuzioni_distribuite r
    JOIN replay.configurazioni c ON c.run_id=r.run_id
    JOIN [#taglio] t ON t.fine_log_utc<=r.fine_log_utc
    WHERE r.run_id=@run AND r.stato='completata' AND c.usa_raw=1
), stati AS (
    -- Le finestre registrano solo gli ordini modificati. rn=1 recupera lo stato
    -- più recente disponibile per ciascun ordine, anche da una finestra precedente.
    SELECT s.*, ROW_NUMBER() OVER (PARTITION BY s.ordine ORDER BY s.chiusura_ns DESC) AS rn
    FROM replay.stato_micro_batch s JOIN prova p ON p.run_id=s.run_id AND s.chiusura_ns<=p.chiusura_ns
), tappe AS (
    -- Gli eventi RAW completano lo stato con cliente e tappe commerciali.
    -- Il cliente si ricava da place order. Il vincolo di unicità evita di sceglierne
    -- uno arbitrariamente. Le esclusioni vengono rilevate dal controllo di cardinalità.
    SELECT o.object_id AS ordine,
           MAX(c.object_id) AS cliente,
           MIN(CASE WHEN e.event_type='place order' THEN e.event_time END) AS inserimento,
           MIN(CASE WHEN e.event_type='confirm order' THEN e.event_time END) AS conferma,
           MIN(CASE WHEN e.event_type='pay order' THEN e.event_time END) AS pagamento
    FROM prova p
    JOIN raw.eventi e ON e.run_id=p.run_id AND e.event_time<p.fine_log_utc
    JOIN raw.eventi_oggetti o ON o.run_id=e.run_id AND o.event_id=e.event_id AND o.qualifier='order'
    LEFT JOIN raw.eventi_oggetti c ON c.run_id=e.run_id AND c.event_id=e.event_id
        AND c.qualifier='customer' AND e.event_type='place order'
    WHERE e.event_type IN ('place order','confirm order','pay order')
    GROUP BY o.object_id
    HAVING COUNT(DISTINCT c.object_id)=1
)

-- Una riga per ordine. La selezione delle tappe esclude gli eventi esattamente
-- sul confine, che appartengono alla finestra successiva.
INSERT INTO [#attesi]
SELECT s.run_id, s.ordine, t.cliente, p.fine_log_utc, t.inserimento, t.conferma, t.pagamento,
       s.prima, s.completa, s.previsti, s.consegnati, s.colli, s.tentativi, s.eccezioni
FROM stati s JOIN prova p ON p.run_id=s.run_id
JOIN tappe t ON t.ordine=s.ordine
WHERE s.rn=1

    -- La ripresa richiede lo stesso run, la stessa chiusura e lo stesso taglio UTC.
    -- Si azzera la variabile per evitare di riusare l'id della finestra precedente.
    SET @batch=NULL;
    SELECT @batch=v.id_consuntivo
    FROM dwh.verifiche_ordini v
    JOIN batch.esecuzioni_consuntivo b ON b.id_consuntivo=v.id_consuntivo
    WHERE v.run_id=@run AND v.chiusura_ns=@ns AND b.fino_a_utc=@fino_a_utc;
    IF @batch IS NULL
    BEGIN
-- Se manca un abbinamento, il batch rilegge OCEL_SOURCE allo stesso taglio.
-- Questo calcolo è indipendente dagli stati incrementali costruiti dal consumer.
DECLARE @avvio datetime2(7) = SYSUTCDATETIME();

INSERT INTO batch.esecuzioni_consuntivo (avvio_utc, fino_a_utc)
VALUES (@avvio, @fino_a_utc);
DECLARE @id bigint = SCOPE_IDENTITY();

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


        SET @batch=@id;
        INSERT INTO dwh.verifiche_ordini (run_id,chiusura_ns,id_consuntivo) VALUES (@run,@ns,@batch);
    END;

-- Prima del confronto si controllano la presenza degli ordini e la cardinalità.
-- Un cliente assente o ambiguo può aver escluso un ordine durante il join.
IF NOT EXISTS (SELECT 1 FROM #attesi)
    THROW 51000, 'Prova senza ordini o priva di RAW verificato.', 1;
IF (SELECT COUNT(*) FROM #attesi) <>
   (SELECT COUNT(DISTINCT ordine) FROM replay.stato_micro_batch WHERE run_id=@run
       AND chiusura_ns <= (SELECT chiusura_ns FROM #taglio))
    THROW 51001, 'Stati senza anagrafica RAW univoca.', 1;
IF (SELECT COUNT(*) FROM #attesi) <>
   (SELECT COUNT(*) FROM batch.consuntivo_ordini WHERE id_consuntivo=@batch)
    THROW 51002, 'Cardinalita diversa dal consuntivo.', 1;

-- EXCEPT confronta i campi comuni, comprese le date eventualmente nulle.
-- A parità di conteggio e con ordini univoci, una differenza segnala anche
-- la sostituzione di un ordine con un altro. Cliente, conferma e pagamento
-- non appartengono al consuntivo e non rientrano in questo confronto.
IF EXISTS (
    SELECT ordine,inserimento_utc,articoli_previsti,articoli_consegnati,colli,
           prima_consegna_utc,consegna_completa_utc,tentativi_falliti,eccezioni_aperte
    FROM #attesi
    EXCEPT
    SELECT ordine,inserimento_utc,articoli_previsti,articoli_consegnati,colli,
           prima_consegna_utc,consegna_completa_utc,tentativi_falliti,eccezioni_aperte
    FROM batch.consuntivo_ordini WHERE id_consuntivo=@batch
) THROW 51003, 'Differenze tra replay e consuntivo.', 1;

    FETCH NEXT FROM finestre INTO @ns;
END;
CLOSE finestre;
DEALLOCATE finestre;

-- #attesi contiene l'ultima finestra. Si pubblica solo se il taglio coincide
-- con la fine del replay. Le finestre precedenti restano nei consuntivi.
IF @fino_a_utc IS NULL OR @fino_a_utc<>@fine THROW 51107, 'Chiusura finale assente.', 1;
IF NOT EXISTS (SELECT 1 FROM dwh.FactOrdini WITH (UPDLOCK,HOLDLOCK) WHERE run_id=@run)
    INSERT INTO dwh.FactOrdini (
        run_id,ordine,cliente,fino_a_utc,inserimento_utc,conferma_utc,pagamento_utc,
        prima_consegna_utc,consegna_completa_utc,articoli_previsti,articoli_consegnati,
        colli,tentativi_falliti,eccezioni_aperte
    ) SELECT * FROM #attesi;

-- Se la prova era già presente, il confronto include tutte le colonne caricate.
-- Le righe discordanti non vengono sovrascritte.
IF (SELECT COUNT(*) FROM dwh.FactOrdini WHERE run_id=@run) <> (SELECT COUNT(*) FROM #attesi)
   OR EXISTS (
       SELECT * FROM #attesi
       EXCEPT
       SELECT run_id,ordine,cliente,fino_a_utc,inserimento_utc,conferma_utc,pagamento_utc,
              prima_consegna_utc,consegna_completa_utc,articoli_previsti,articoli_consegnati,
              colli,tentativi_falliti,eccezioni_aperte
       FROM dwh.FactOrdini WHERE run_id=@run
   ) THROW 51004, 'FactOrdini discordante. Nessuna sovrascrittura.', 1;

COMMIT;
END TRY
BEGIN CATCH

    -- Il rilancio dell'errore originale consente a Hop di seguire il ramo di errore.
    IF XACT_STATE()<>0 ROLLBACK;
    THROW;
END CATCH;
