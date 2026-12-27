-- Selezionare una campagna oppure lasciare NULL e indicare uno o due replay.
-- Per una singola prova impostare @seconda a NULL. Tutte le durate sono in ms reali.
USE LOGISTICS_DWH;
DECLARE @campagna nvarchar(64) = NULL, @prima bigint = 94, @seconda bigint = NULL;
DECLARE @prove TABLE (run_id bigint PRIMARY KEY);
INSERT @prove
SELECT r.run_id
FROM replay.esecuzioni_distribuite r
JOIN replay.configurazioni c ON c.run_id=r.run_id
WHERE r.stato='completata' AND (
    (@campagna IS NULL AND r.run_id IN (@prima,@seconda)) OR c.campagna=@campagna
);
IF NOT EXISTS (SELECT 1 FROM @prove)
   OR (@campagna IS NULL AND (SELECT COUNT(*) FROM @prove) <> IIF(@seconda IS NULL,1,2))
    THROW 51210, 'Verificare gli ID e il completamento delle prove.', 1;
IF (SELECT COUNT(*) FROM (
    SELECT DISTINCT inizio_log_utc, fine_log_utc, fattore_replay, velocita
    FROM replay.esecuzioni_distribuite r JOIN @prove p ON p.run_id=r.run_id
) periodi) <> 1
    THROW 51211, 'Confrontare lo stesso periodo e la stessa accelerazione.', 1;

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
    WHERE e.run_id IN (SELECT run_id FROM @prove) AND r.stato = 'completata'
      AND e.percorso = 'event-driven' AND m.percorso = 'micro-batch'
      AND e.invio_a_pubblicazione_ms IS NOT NULL AND m.invio_a_pubblicazione_ms IS NOT NULL
), comuni AS (
    SELECT c.* FROM coppie c
    WHERE (SELECT COUNT(DISTINCT a.run_id) FROM coppie a WHERE a.evento=c.evento) = (SELECT COUNT(*) FROM @prove)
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

-- Una riga per episodio RAW, indipendentemente dal numero di ordini.
-- Se uno dei due estremi cade fuori dal replay la relativa misura resta NULL.
SELECT p.run_id, cfg.scenario, cfg.replica, cfg.finestra_minuti, x.package_id AS collo,
    x.evento_apertura, x.evento_chiusura,
    ROUND((a.pubblicazione_ns-a.pianificato_ns)/1000000.0,2) AS apertura_ms,
    ROUND((c.pubblicazione_ns-c.pianificato_ns)/1000000.0,2) AS chiusura_ms,
    ROUND((a.pubblicazione_ns-a.invio_ns)/1000000.0,2) AS apertura_da_invio_ms,
    ROUND((ma.pubblicazione_ns-a.pubblicazione_ns)/1000000.0,2) AS anticipo_apertura_ms,
    ROUND((mc.pubblicazione_ns-c.pubblicazione_ns)/1000000.0,2) AS anticipo_chiusura_ms,
    ROUND((c.pubblicazione_ns-a.pubblicazione_ns)/1000000.0,2) AS visibilita_ms,
    ROUND(CASE WHEN a.pubblicazione_ns>=c.pianificato_ns THEN 0
               ELSE (c.pianificato_ns-a.pubblicazione_ns)/1000000.0 END,2) AS tempo_residuo_ms
FROM @prove p
JOIN replay.configurazioni cfg ON cfg.run_id=p.run_id
JOIN ops.eccezioni_consegna x ON x.run_id=p.run_id
LEFT JOIN replay.misure_latenza a ON a.run_id=p.run_id AND a.evento=x.evento_apertura AND a.percorso='event-driven'
LEFT JOIN replay.misure_latenza c ON c.run_id=p.run_id AND c.evento=x.evento_chiusura AND c.percorso='event-driven'
LEFT JOIN replay.misure_latenza ma ON ma.run_id=p.run_id AND ma.posizione=a.posizione AND ma.percorso='micro-batch'
LEFT JOIN replay.misure_latenza mc ON mc.run_id=p.run_id AND mc.posizione=c.posizione AND mc.percorso='micro-batch'
WHERE a.evento IS NOT NULL OR c.evento IS NOT NULL
ORDER BY x.package_id, cfg.replica, cfg.finestra_minuti, p.run_id;
