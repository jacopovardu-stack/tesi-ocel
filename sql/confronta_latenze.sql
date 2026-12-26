-- Confronto in sola lettura. Usare due prove dello stesso periodo e alla stessa velocità.
USE LOGISTICS_DWH;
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
