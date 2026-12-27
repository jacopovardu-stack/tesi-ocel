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

-- Confronto finale valido per ogni periodo, anche quando il numero di ordini cambia.
IF NOT EXISTS (
    SELECT 1 FROM dwh.verifiche_ordini v
    JOIN replay.esecuzioni_distribuite r ON r.run_id=v.run_id
    JOIN batch.esecuzioni_consuntivo b ON b.id_consuntivo=v.id_consuntivo
    WHERE v.run_id=@run AND b.fino_a_utc=r.fine_log_utc
      AND b.ordini=(SELECT COUNT(*) FROM dwh.FactOrdini WHERE run_id=@run)
) THROW 51110, 'Ordini diversi dal consuntivo finale o taglio finale assente.', 1;
