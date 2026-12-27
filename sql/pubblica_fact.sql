-- #attesi contiene lo stato ricostruito dal RAW e dalle finestre.
-- La transazione del chiamante comprende anche il controllo contro il batch.
SET NOCOUNT ON;
SET XACT_ABORT ON;
DECLARE @run bigint=?, @batch bigint=?;
IF NOT EXISTS (SELECT 1 FROM #attesi)
    THROW 51000, 'Prova senza ordini o priva di RAW verificato.', 1;
IF (SELECT COUNT(*) FROM #attesi) <>
   (SELECT COUNT(DISTINCT ordine) FROM replay.stato_micro_batch WHERE run_id=@run
       AND chiusura_ns <= (SELECT chiusura_ns FROM #taglio))
    THROW 51001, 'Stati senza anagrafica RAW univoca.', 1;
IF (SELECT COUNT(*) FROM #attesi) <>
   (SELECT COUNT(*) FROM batch.consuntivo_ordini WHERE id_consuntivo=@batch)
    THROW 51002, 'Cardinalita diversa dal consuntivo.', 1;
IF EXISTS (
    SELECT ordine,inserimento_utc,articoli_previsti,articoli_consegnati,colli,
           prima_consegna_utc,consegna_completa_utc,tentativi_falliti,eccezioni_aperte
    FROM #attesi
    EXCEPT
    SELECT ordine,inserimento_utc,articoli_previsti,articoli_consegnati,colli,
           prima_consegna_utc,consegna_completa_utc,tentativi_falliti,eccezioni_aperte
    FROM batch.consuntivo_ordini WHERE id_consuntivo=@batch
) THROW 51003, 'Differenze tra replay e consuntivo.', 1;

-- I tagli intermedi vengono riconciliati nella tabella temporanea.
IF (SELECT fine_log_utc FROM #taglio) < (SELECT fine_log_utc FROM replay.esecuzioni_distribuite WHERE run_id=@run)
BEGIN
    SELECT 'verificati', COUNT(*) FROM #attesi;
    RETURN;
END;
IF NOT EXISTS (SELECT 1 FROM dwh.FactOrdini WITH (UPDLOCK,HOLDLOCK) WHERE run_id=@run)
    INSERT INTO dwh.FactOrdini (
        run_id,ordine,cliente,fino_a_utc,inserimento_utc,conferma_utc,pagamento_utc,
        prima_consegna_utc,consegna_completa_utc,articoli_previsti,articoli_consegnati,
        colli,tentativi_falliti,eccezioni_aperte
    ) SELECT * FROM #attesi;

IF (SELECT COUNT(*) FROM dwh.FactOrdini WHERE run_id=@run) <> (SELECT COUNT(*) FROM #attesi)
   OR EXISTS (
       SELECT * FROM #attesi
       EXCEPT
       SELECT run_id,ordine,cliente,fino_a_utc,inserimento_utc,conferma_utc,pagamento_utc,
              prima_consegna_utc,consegna_completa_utc,articoli_previsti,articoli_consegnati,
              colli,tentativi_falliti,eccezioni_aperte
       FROM dwh.FactOrdini WHERE run_id=@run
   ) THROW 51004, 'FactOrdini discordante. Nessuna sovrascrittura.', 1;
SELECT stato, COUNT(*) FROM dwh.FactOrdini WHERE run_id=@run GROUP BY stato ORDER BY stato;
