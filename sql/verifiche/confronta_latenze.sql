-- Confronto in sola lettura. Usare due prove dello stesso periodo e alla stessa velocità.
USE LOGISTICS_DWH;
-- Prima griglia: confronto appaiato. Seconda: episodio comune alle prove elencate.
DECLARE @prove TABLE (run_id bigint PRIMARY KEY);
INSERT @prove VALUES (26),(27),(28),(29),(30),(31);
DECLARE @apertura nvarchar(128)=N'fail_p-660995_273', @chiusura nvarchar(128)=N'deliver_p-660995';
DECLARE @prima bigint = 15, @seconda bigint = 16;

-- Una coppia per evento pubblicato da entrambi i percorsi, anche per colli condivisi.
WITH coppie AS (
    SELECT e.run_id, e.evento,
           e.invio_a_pubblicazione_ms AS ops_ms,
           m.invio_a_pubblicazione_ms AS lotto_ms,
           m.invio_a_pubblicazione_ms - e.invio_a_pubblicazione_ms AS anticipo_ms
    FROM replay.latenze_replay e
    JOIN replay.latenze_replay m ON m.run_id = e.run_id
        AND m.posizione = e.posizione AND m.evento = e.evento
    JOIN replay.esecuzioni_distribuite r ON r.run_id = e.run_id
    WHERE e.run_id IN (@prima, @seconda) AND r.stato = 'completata'
      AND e.percorso = 'event-driven' AND m.percorso = 'micro-batch'
      AND e.invio_a_pubblicazione_ms IS NOT NULL AND m.invio_a_pubblicazione_ms IS NOT NULL
), comuni AS (
    SELECT c.* FROM coppie c
    WHERE EXISTS (SELECT 1 FROM coppie a WHERE a.run_id <> c.run_id AND a.evento = c.evento)
), statistiche AS (
    SELECT *,
        PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY anticipo_ms) OVER (PARTITION BY run_id) AS mediana,
        PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY ops_ms) OVER (PARTITION BY run_id) AS p95
    FROM comuni
)
SELECT run_id, COUNT(*) AS eventi_comuni,
       SUM(CASE WHEN anticipo_ms > 0 THEN 1 ELSE 0 END) AS ops_in_anticipo,
       CAST(AVG(ops_ms) AS decimal(18,2)) AS media_ops_ms,
       CAST(MAX(p95) AS decimal(18,2)) AS p95_ops_ms,
       CAST(AVG(lotto_ms) AS decimal(18,2)) AS media_lotto_ms,
       CAST(AVG(anticipo_ms) AS decimal(18,2)) AS anticipo_medio_ms,
       CAST(MAX(mediana) AS decimal(18,2)) AS anticipo_mediano_ms
FROM statistiche
GROUP BY run_id
ORDER BY run_id;

-- Il tempo pianificato comprende il trattenimento prima della raffica.
-- Un valore positivo dell'anticipo indica che OPS precede il micro-batch.
-- Una pubblicazione mancante lascia NULL il relativo indicatore.
;WITH episodio AS (
    SELECT p.run_id, m.evento, m.pianificato_ns, m.invio_ns,
           m.pubblicazione_ns AS ops_ns, b.pubblicazione_ns AS lotto_ns
    FROM @prove p
    JOIN replay.esecuzioni_distribuite r ON r.run_id=p.run_id AND r.stato='completata'
    JOIN replay.misure_latenza m ON m.run_id=p.run_id AND m.percorso='event-driven'
        AND m.evento IN (@apertura,@chiusura)
    LEFT JOIN replay.misure_latenza b ON b.run_id=p.run_id AND b.percorso='micro-batch'
        AND b.posizione=m.posizione AND b.evento=m.evento
)
SELECT p.run_id,
    ROUND((a.ops_ns-a.pianificato_ns)/1000000.0,2) AS apertura_ms,
    ROUND((c.ops_ns-c.pianificato_ns)/1000000.0,2) AS chiusura_ms,
    ROUND((a.ops_ns-a.invio_ns)/1000000.0,2) AS apertura_da_invio_ms,
    ROUND((a.lotto_ns-a.ops_ns)/1000000.0,2) AS anticipo_apertura_ms,
    ROUND((c.lotto_ns-c.ops_ns)/1000000.0,2) AS anticipo_chiusura_ms,
    ROUND((c.ops_ns-a.ops_ns)/1000000.0,2) AS visibilita_ms,
    -- Tempo residuo prima della consegna simulata, anche se OPS chiude in ritardo.
    ROUND(CASE WHEN a.ops_ns>=c.pianificato_ns THEN 0
               ELSE (c.pianificato_ns-a.ops_ns)/1000000.0 END,2) AS tempo_residuo_ms
FROM @prove p
LEFT JOIN episodio a ON a.run_id=p.run_id AND a.evento=@apertura
LEFT JOIN episodio c ON c.run_id=p.run_id AND c.evento=@chiusura
ORDER BY p.run_id;
