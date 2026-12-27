-- Controllo manuale su una prova della demo con il medesimo intervallo.
USE LOGISTICS_DWH;
DECLARE @run bigint=23;
-- Test di regressione sul replay 23 del 20 febbraio 2024, fino alle 17 UTC.
-- Le tre quantità provengono dal collaudo originario. Altri intervalli possono
-- avere distribuzioni diverse e restano soggetti ai controlli per finestra.
IF (
    (SELECT COUNT(*) FROM dwh.FactOrdini WHERE run_id=@run)<>1807 OR
    (SELECT COUNT(*) FROM dwh.FactOrdini WHERE run_id=@run AND stato='COMPLETO')<>1730 OR
    (SELECT COUNT(*) FROM dwh.FactOrdini WHERE run_id=@run AND stato='PARZIALE')<>38 OR
    (SELECT COUNT(*) FROM dwh.FactOrdini WHERE run_id=@run AND stato='APERTO')<>39
) THROW 51110, 'Risultati diversi dal collaudo di riferimento.', 1;
