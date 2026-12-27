-- Eseguire una volta in SSMS dopo l’inizializzazione DWH e un replay RAW.
-- Filtrare sempre per run_id. I due risultati hanno granularità differenti.
USE LOGISTICS_DWH;
GO
CREATE OR ALTER VIEW dwh.KpiOrdini AS
SELECT run_id, fino_a_utc, stato,
       COUNT_BIG(*) AS ordini,
       SUM(CONVERT(bigint, CASE WHEN tentativi_falliti>0 THEN 1 ELSE 0 END)) AS ordini_con_fallimenti,
       AVG(CONVERT(decimal(19,3),tempo_consegna_completa_s))/86400.0 AS giorni_medi_consegna_completa
FROM dwh.FactOrdini
GROUP BY run_id, fino_a_utc, stato;
GO
-- Gli episodi comprendono lo storico precaricato. Una chiusura assente
-- lascia la durata NULL. Ogni tentativo fisico si conta una sola volta.
CREATE OR ALTER VIEW dwh.KpiEpisodi AS
SELECT e.run_id, e.package_id, e.evento_apertura, e.stato, e.numero_tentativi,
       e.data_apertura, e.data_chiusura,
       DATEDIFF_BIG(second,e.data_apertura,e.data_chiusura) AS durata_secondi
FROM ops.eccezioni_consegna e
JOIN replay.esecuzioni_distribuite r ON r.run_id=e.run_id
WHERE r.stato='completata';
GO
