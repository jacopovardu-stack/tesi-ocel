-- In SSMS sostituire NULL con il run_id della prova da recuperare.
USE LOGISTICS_DWH;
DECLARE @run_id bigint = NULL;

IF @@TRANCOUNT > 0 OR (@@OPTIONS & 2) = 2
BEGIN
    RAISERROR('Usare una sessione senza transazioni aperte o implicite.', 16, 1);
    RETURN;
END;

SET XACT_ABORT ON;
IF NOT EXISTS (
    SELECT 1 FROM replay.esecuzioni_distribuite
    WHERE run_id = @run_id AND stato IN ('errore', 'interrotta')
)
    THROW 51010, 'Indicare il run_id di una prova interrotta o in errore.', 1;

IF NOT EXISTS (SELECT 1 FROM raw.eventi WHERE run_id = @run_id)
    THROW 51011, 'Nessun evento RAW disponibile per questa prova.', 1;

-- Le due procedure devono riuscire insieme. Lo stato del replay resta invariato.
BEGIN TRANSACTION;
EXEC ops.sp_GestisciEccezioneConsegna @run_id;
EXEC ops.sp_GestisciIndisponibilitaArticolo @run_id;
COMMIT;

SELECT @run_id AS run_id,
       (SELECT COUNT(*) FROM raw.eventi WHERE run_id = @run_id) AS eventi_raw,
       (SELECT COUNT(*) FROM ops.eccezioni_consegna WHERE run_id = @run_id) AS episodi_consegna,
       (SELECT COUNT(*) FROM ops.indisponibilita_articoli WHERE run_id = @run_id) AS indisponibilita;
