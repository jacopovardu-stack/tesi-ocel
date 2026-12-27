-- SSMS: eseguire il file intero. Solo letture sul DWH e tabelle temporanee.
USE LOGISTICS_DWH;
SET NOCOUNT ON;
DECLARE @campagna nvarchar(64)=N'demo01';
DROP TABLE IF EXISTS #ocel_demo_prove, #ocel_demo_eventi, #ocel_demo_kpi;

-- 1. Verifica del piano completo, inclusa l'impronta tra gruppi diversi.
SELECT c.run_id,c.replica,c.scenario,c.impronta_sha256,b.seme,b.modalita_temporale AS modo,
       r.inizio_log_utc,r.fine_log_utc,r.fattore_replay,r.velocita,c.finestra_minuti,c.usa_raw
INTO #ocel_demo_prove
FROM replay.configurazioni c
JOIN replay.esecuzioni_distribuite r ON r.run_id=c.run_id
JOIN replay.profili_broker b ON b.run_id=c.run_id
WHERE c.campagna=@campagna AND r.stato='completata';

IF (SELECT COUNT(*) FROM #ocel_demo_prove)<>60
   OR (SELECT COUNT(DISTINCT impronta_sha256) FROM #ocel_demo_prove)<>1
   OR EXISTS (SELECT 1 FROM #ocel_demo_prove GROUP BY scenario,modo,replica HAVING COUNT(*)<>1)
   OR EXISTS (SELECT 1 FROM #ocel_demo_prove WHERE scenario IS NULL OR scenario NOT IN ('A','B','C','D','E','F')
      OR modo NOT IN ('stress','proporzionale') OR replica NOT BETWEEN 1 AND 5 OR seme<>41+replica
      OR inizio_log_utc<>'2024-02-20T15:00:00+00:00' OR fine_log_utc<>'2024-02-20T17:00:00+00:00'
      OR fattore_replay<>60 OR velocita<>2 OR finestra_minuti<>60 OR usa_raw<>1)
    THROW 51200, 'Controllare le 60 combinazioni, il periodo, i semi e la versione del codice.', 1;

-- Una riga per evento live. I marcatori e il precaricamento sono esclusi.
-- Un evento è fuori ordine se un successore è già arrivato.
SELECT p.run_id,e.evento,e.posizione,e.pianificato_ns,e.pubblicazione_ns AS ops_ns,
       b.pubblicazione_ns AS lotto_ns,
       (e.disponibile_broker_ns-e.ingresso_broker_ns-e.servizio_broker_ns-e.ritardo_trasporto_ns)/1e6 AS coda_ms,
       (e.inizio_elaborazione_ns-e.ricezione_ns)/1e6 AS attesa_ms,
       CASE WHEN e.posizione < MAX(e.posizione) OVER
          (PARTITION BY p.run_id ORDER BY e.posizione_arrivo ROWS UNBOUNDED PRECEDING)
          THEN 1 ELSE 0 END AS tardivo
INTO #ocel_demo_eventi
FROM #ocel_demo_prove p
JOIN replay.misure_latenza e ON e.run_id=p.run_id AND e.percorso='event-driven'
JOIN replay.misure_latenza b ON b.run_id=p.run_id AND b.percorso='micro-batch'
    AND b.posizione=e.posizione AND b.evento=e.evento
JOIN replay.eventi_micro_batch l ON l.run_id=p.run_id AND l.posizione=e.posizione AND l.evento=e.evento
WHERE e.evento IS NOT NULL;

IF EXISTS (SELECT 1 FROM #ocel_demo_prove p LEFT JOIN #ocel_demo_eventi e ON e.run_id=p.run_id
           GROUP BY p.run_id HAVING COUNT(DISTINCT e.evento)<>20 OR COUNT(e.lotto_ns)<>20
           OR COUNT(e.attesa_ms)<>20 OR COUNT(e.ops_ns)=0)
   OR EXISTS (SELECT 1 FROM #ocel_demo_prove p LEFT JOIN replay.finestre_micro_batch f
              ON f.run_id=p.run_id AND f.chiusura_ns>0 GROUP BY p.run_id
              HAVING COUNT(f.posizione)<>2 OR SUM(f.eventi)<>20)
    THROW 51201, 'Campione incompleto: attesi 20 eventi, pubblicazioni OPS e 2 lotti per replay.', 1;

-- Verifica degli stati finali rispetto alla prima prova, compresi gli ordini mancanti.
DECLARE @base bigint=(SELECT MIN(run_id) FROM #ocel_demo_prove);
-- Il numero di movimenti per ordine può differire dal numero di eventi OPS.
-- Confrontare gli identificativi effettivi e la presenza di pubblicazione.
IF EXISTS (SELECT evento FROM #ocel_demo_eventi GROUP BY evento
           HAVING COUNT(*)<>60 OR COUNT(ops_ns) NOT IN (0,60))
    THROW 51204, 'Eventi o copertura delle pubblicazioni OPS diversi tra le prove.', 1;

DROP TABLE IF EXISTS #ocel_demo_stati;
WITH ordinati AS (
    SELECT s.*, ROW_NUMBER() OVER (PARTITION BY s.run_id,s.ordine ORDER BY s.chiusura_ns DESC) AS rn
    FROM replay.stato_micro_batch s JOIN #ocel_demo_prove p ON p.run_id=s.run_id
)
SELECT run_id,ordine,previsti,consegnati,colli,prima,completa,tentativi,eccezioni
INTO #ocel_demo_stati FROM ordinati WHERE rn=1;

IF EXISTS (SELECT 1 FROM #ocel_demo_prove p LEFT JOIN #ocel_demo_stati s ON s.run_id=p.run_id
           GROUP BY p.run_id HAVING COUNT(s.ordine)<>1807)
   OR EXISTS (SELECT ordine,previsti,consegnati,colli,prima,completa,tentativi,eccezioni FROM #ocel_demo_stati
              EXCEPT
              SELECT ordine,previsti,consegnati,colli,prima,completa,tentativi,eccezioni FROM #ocel_demo_stati WHERE run_id=@base)
    THROW 51202, 'Numero o contenuto degli stati finali discordante.', 1;

-- I tempi sono ms reali. Lo stesso collo è osservato in ogni replica.
-- Il residuo termina alla consegna pianificata anche se OPS chiude più tardi.
WITH carico AS (
    SELECT run_id, SUM(tardivo)*100.0/COUNT(*) AS fuori_ordine_pct,
           MAX(coda_ms) AS coda_max_ms, AVG(attesa_ms) AS attesa_media_ms,
           AVG((lotto_ns-ops_ns)/1e6) AS anticipo_medio_ops_ms
    FROM #ocel_demo_eventi GROUP BY run_id
)
SELECT p.run_id,p.scenario,p.modo,p.replica,p.seme,
       (a.ops_ns-a.pianificato_ns)/1e6 AS apertura_ms,
       (c.ops_ns-c.pianificato_ns)/1e6 AS chiusura_ms,
       (a.lotto_ns-a.ops_ns)/1e6 AS anticipo_ms,
       (c.ops_ns-a.ops_ns)/1e6 AS visibilita_ms,
       CASE WHEN a.ops_ns<c.pianificato_ns THEN (c.pianificato_ns-a.ops_ns)/1e6 ELSE 0 END AS residuo_ms,
       g.fuori_ordine_pct,g.coda_max_ms,g.attesa_media_ms,g.anticipo_medio_ops_ms
INTO #ocel_demo_kpi
FROM #ocel_demo_prove p JOIN carico g ON g.run_id=p.run_id
JOIN #ocel_demo_eventi a ON a.run_id=p.run_id AND a.evento=N'fail_p-660995_273'
JOIN #ocel_demo_eventi c ON c.run_id=p.run_id AND c.evento=N'deliver_p-660995'
WHERE a.ops_ns IS NOT NULL AND c.ops_ns>=a.ops_ns;

IF (SELECT COUNT(*) FROM #ocel_demo_kpi)<>60
    THROW 51203, 'Episodio di consegna incompleto o incoerente.', 1;

SELECT COUNT(*) AS prove,COUNT(DISTINCT impronta_sha256) AS impronte,
       (SELECT COUNT(*) FROM #ocel_demo_eventi) AS eventi_abbinati,
       (SELECT COUNT(*) FROM #ocel_demo_stati WHERE run_id=@base) AS ordini_identici_per_prova
FROM #ocel_demo_prove;

-- 2. Ogni replica pesa una volta. Anticipo positivo = OPS precede il lotto.
;WITH mediane AS (
    SELECT *, PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY anticipo_ms)
              OVER (PARTITION BY scenario,modo) AS mediana,
              PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY residuo_ms)
              OVER (PARTITION BY scenario,modo) AS residuo
    FROM #ocel_demo_kpi
)
SELECT scenario,modo,COUNT(*) AS n,
       ROUND(MAX(mediana),2) AS anticipo_mediano_ms,
       ROUND(AVG(anticipo_ms),2) AS media_ms, ROUND(STDEV(anticipo_ms),2) AS dev_std_ms,
       ROUND(MIN(anticipo_ms),2) AS min_ms,ROUND(MAX(anticipo_ms),2) AS max_ms,
       SUM(CASE WHEN anticipo_ms>0 THEN 1 ELSE 0 END) AS ops_prima,
       ROUND(MAX(residuo),2) AS residuo_mediano_ms,
       SUM(CASE WHEN residuo_ms>0 THEN 1 ELSE 0 END) AS prima_della_consegna
FROM mediane GROUP BY scenario,modo ORDER BY scenario,modo;

-- 3. Variazione dell'anticipo rispetto a D a parità di replica, seme e modalità.
;WITH coppie AS (
    SELECT k.scenario,k.modo,k.anticipo_ms-d.anticipo_ms AS delta_ms
    FROM #ocel_demo_kpi k JOIN #ocel_demo_kpi d ON d.scenario='D' AND d.modo=k.modo
        AND d.replica=k.replica AND d.seme=k.seme
    WHERE k.scenario IN ('E','F')
), differenze AS (
    SELECT *, PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY delta_ms)
        OVER (PARTITION BY scenario,modo) AS mediana FROM coppie
)
SELECT scenario,modo,COUNT(*) AS coppie,ROUND(MAX(mediana),2) AS delta_mediano_ms,
       SUM(CASE WHEN delta_ms<0 THEN 1 ELSE 0 END) AS anticipi_ridotti
FROM differenze GROUP BY scenario,modo ORDER BY scenario,modo;

-- 4. Dettaglio delle singole prove. L'ultima colonna considera tutti gli eventi OPS.
SELECT run_id,scenario,modo,replica,seme,ROUND(apertura_ms,2) AS apertura_ms,
       ROUND(chiusura_ms,2) AS chiusura_ms,ROUND(anticipo_ms,2) AS anticipo_ms,
       ROUND(visibilita_ms,2) AS visibilita_ms,ROUND(residuo_ms,2) AS residuo_ms,
       CAST(fuori_ordine_pct AS decimal(5,1)) AS fuori_ordine_pct,
       ROUND(coda_max_ms,2) AS coda_max_ms,ROUND(attesa_media_ms,2) AS attesa_media_ms,
       ROUND(anticipo_medio_ops_ms,2) AS anticipo_medio_ops_ms
FROM #ocel_demo_kpi ORDER BY scenario,modo,replica;
