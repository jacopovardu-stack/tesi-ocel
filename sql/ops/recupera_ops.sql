-- NULL esegue il collaudo con rollback. Per recuperare davvero indicare il run_id.
USE LOGISTICS_DWH;
DECLARE @run_id bigint = NULL;

IF @@TRANCOUNT > 0 OR (@@OPTIONS & 2) = 2
BEGIN
    RAISERROR('Usare una sessione senza transazioni aperte o implicite.', 16, 1);
    RETURN;
END;

SET XACT_ABORT ON;
DECLARE @test bit = CASE WHEN @run_id IS NULL THEN 1 ELSE 0 END;
-- Consegne e indisponibilità si recuperano insieme. Il recupero non completa gli eventuali lotti mancanti.
BEGIN TRANSACTION;
IF @test = 1
BEGIN
    -- Simula un arresto dopo RAW e prima di OPS in un'esecuzione temporanea.
    SET @run_id = -1;
    DECLARE @origine bigint = (
        SELECT MAX(run_id) FROM (
            SELECT run_id FROM raw.eventi
            WHERE event_id IN ('fail_p-660995_273', 'deliver_p-660995', 'out_of_stock_i-886960')
            GROUP BY run_id HAVING COUNT(*) = 3
        ) AS demo
    );
    IF @origine IS NULL OR EXISTS (SELECT 1 FROM raw.eventi WHERE run_id = -1)
        THROW 51012, 'Demo RAW assente o identificativo di prova occupato.', 1;

    INSERT replay.esecuzioni_distribuite
        (run_id, stato, avvio_utc, inizio_log_utc, fine_log_utc, fattore_replay, velocita)
    SELECT -1, 'interrotta', SYSUTCDATETIME(), inizio_log_utc, fine_log_utc, fattore_replay, velocita
    FROM replay.esecuzioni_distribuite WHERE run_id = @origine;
    INSERT raw.eventi (run_id, event_id, event_type, event_time, broker_position)
    SELECT -1, event_id, event_type, event_time, broker_position FROM raw.eventi
    WHERE run_id = @origine AND event_id IN ('fail_p-660995_273', 'deliver_p-660995', 'out_of_stock_i-886960');

    INSERT raw.oggetti (run_id, object_id, object_type)
    SELECT -1, object_id, object_type FROM raw.oggetti
    WHERE run_id = @origine AND object_id IN (
        SELECT object_id FROM raw.eventi_oggetti WHERE run_id = @origine
        AND event_id IN (SELECT event_id FROM raw.eventi WHERE run_id = -1)
        UNION SELECT source_id FROM raw.relazioni_oggetti
        WHERE run_id = @origine AND target_id = 'i-886960' AND qualifier = 'comprises'
    );
    INSERT raw.eventi_oggetti (run_id, event_id, object_id, qualifier)
    SELECT -1, event_id, object_id, qualifier FROM raw.eventi_oggetti WHERE run_id = @origine
    AND event_id IN (SELECT event_id FROM raw.eventi WHERE run_id = -1);
    INSERT raw.relazioni_oggetti (run_id, source_id, target_id, qualifier)
    SELECT -1, source_id, target_id, qualifier FROM raw.relazioni_oggetti
    WHERE run_id = @origine AND target_id = 'i-886960' AND qualifier = 'comprises';
END;
IF NOT EXISTS (
    SELECT 1 FROM replay.esecuzioni_distribuite
    WHERE run_id = @run_id AND stato IN ('errore', 'interrotta')
)
    THROW 51010, 'Indicare il run_id di una prova interrotta o in errore.', 1;

IF NOT EXISTS (SELECT 1 FROM raw.eventi WHERE run_id = @run_id)
    THROW 51011, 'Nessun evento RAW disponibile per questa prova.', 1;

-- Le due procedure devono riuscire insieme. Lo stato del replay resta invariato.
EXEC ops.sp_GestisciEccezioneConsegna @run_id;
EXEC ops.sp_GestisciIndisponibilitaArticolo @run_id;

IF @test = 1
BEGIN
    IF NOT EXISTS (SELECT 1 FROM ops.eccezioni_consegna WHERE run_id = -1
                   AND package_id = 'p-660995' AND stato = 'RISOLTA' AND numero_tentativi = 1)
       OR NOT EXISTS (SELECT 1 FROM ops.indisponibilita_articoli WHERE run_id = -1
                      AND item_id = 'i-886960' AND stato = 'INDISPONIBILE')
        THROW 51013, 'Recupero OPS incompleto.', 1;
    EXEC ops.sp_GestisciEccezioneConsegna @run_id;
    EXEC ops.sp_GestisciIndisponibilitaArticolo @run_id;
    IF (SELECT COUNT(*) FROM ops.eccezioni_consegna WHERE run_id = -1) <> 1
       OR (SELECT COUNT(*) FROM ops.indisponibilita_articoli WHERE run_id = -1) <> 1
        THROW 51014, 'Conteggi discordanti dopo il secondo recupero.', 1;
    ROLLBACK;
    SELECT 'OK - 2 episodi recuperati, nessun duplicato, prova annullata' AS esito;
    RETURN;
END;
COMMIT;

SELECT @run_id AS run_id,
       (SELECT COUNT(*) FROM raw.eventi WHERE run_id = @run_id) AS eventi_raw,
       (SELECT COUNT(*) FROM ops.eccezioni_consegna WHERE run_id = @run_id) AS episodi_consegna,
       (SELECT COUNT(*) FROM ops.indisponibilita_articoli WHERE run_id = @run_id) AS indisponibilita;
