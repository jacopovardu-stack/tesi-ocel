-- Controllo successivo al commit. Un errore interrompe il workflow in Hop,
-- ma le righe già confermate restano disponibili per la diagnosi.
SET NOCOUNT ON;
DECLARE @run bigint=${RUN_ID};
IF NOT EXISTS (SELECT 1 FROM dwh.FactOrdini WHERE run_id=@run)
    THROW 51108, 'FactOrdini vuota.', 1;

-- La chiusura zero rappresenta il precaricamento. Ogni chiusura successiva
-- deve avere un abbinamento con un consuntivo del medesimo replay.
IF EXISTS (
    SELECT chiusura_ns FROM replay.finestre_micro_batch WHERE run_id=@run AND chiusura_ns>0
    EXCEPT SELECT chiusura_ns FROM dwh.verifiche_ordini WHERE run_id=@run
) THROW 51109, 'Una finestra risulta senza consuntivo.', 1;

-- Test di regressione sul replay 23 del 20 febbraio 2024, fino alle 17 UTC.
-- Le tre quantità provengono dal collaudo originario. Altri intervalli possono
-- avere distribuzioni diverse e restano soggetti ai controlli per finestra.
IF @run=23 AND (
    (SELECT COUNT(*) FROM dwh.FactOrdini WHERE run_id=23)<>1807 OR
    (SELECT COUNT(*) FROM dwh.FactOrdini WHERE run_id=23 AND stato='COMPLETO')<>1730 OR
    (SELECT COUNT(*) FROM dwh.FactOrdini WHERE run_id=23 AND stato='PARZIALE')<>38 OR
    (SELECT COUNT(*) FROM dwh.FactOrdini WHERE run_id=23 AND stato='APERTO')<>39
) THROW 51110, 'Risultati diversi dal collaudo del replay 23.', 1;
