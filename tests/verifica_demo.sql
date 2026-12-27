-- Controllo manuale su una prova della demo con il medesimo intervallo.
USE LOGISTICS_DWH;
DECLARE @run bigint=93;
-- Test di regressione sulla demo del 20 febbraio 2024, fino alle 17 UTC.
-- Le tre quantità provengono dal collaudo originario. Altri intervalli possono
-- avere distribuzioni diverse e restano soggetti ai controlli per finestra.
IF (
    (SELECT COUNT(*) FROM dwh.FactOrdini WHERE run_id=@run)<>1807 OR
    (SELECT COUNT(*) FROM dwh.FactOrdini WHERE run_id=@run AND stato='COMPLETO')<>1730 OR
    (SELECT COUNT(*) FROM dwh.FactOrdini WHERE run_id=@run AND stato='PARZIALE')<>38 OR
    (SELECT COUNT(*) FROM dwh.FactOrdini WHERE run_id=@run AND stato='APERTO')<>39
) THROW 51110, 'Risultati diversi dal collaudo di riferimento.', 1;

-- 1. Verifica degli stati degli ordini
SELECT
    stato,
    COUNT(*) AS totale_ordini
FROM dwh.FactOrdini
WHERE run_id = @run
GROUP BY stato;

-- 2. Verifica dei consuntivi
SELECT
    v.run_id,
    v.id_consuntivo,
    b.fino_a_utc,
    b.ordini,
    b.calcolo_ms
FROM dwh.verifiche_ordini v
JOIN batch.esecuzioni_consuntivo b
    ON v.id_consuntivo = b.id_consuntivo
WHERE v.run_id = @run;

-- 3. Verifica del registro ETL
SELECT
    id_esecuzione,
    run_id,
    tipo_caricamento,
    stato,
    durata_ms,
    numero_errori
FROM etl.esecuzioni
WHERE run_id = @run
ORDER BY id_esecuzione;