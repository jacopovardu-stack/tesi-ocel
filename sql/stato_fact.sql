-- Stato al taglio esclusivo della finestra. Anche gli ordini del precaricamento
-- rimasti invariati dopo l'inizio devono comparire nel risultato.
WITH prova AS (
    SELECT r.run_id, t.fine_log_utc, t.chiusura_ns
    FROM replay.esecuzioni_distribuite r
    JOIN replay.configurazioni c ON c.run_id=r.run_id
    JOIN [#taglio] t ON t.fine_log_utc<=r.fine_log_utc
    WHERE r.run_id=? AND r.stato='completata' AND c.usa_raw=1
), stati AS (
    SELECT s.*, ROW_NUMBER() OVER (PARTITION BY s.ordine ORDER BY s.chiusura_ns DESC) AS rn
    FROM replay.stato_micro_batch s JOIN prova p ON p.run_id=s.run_id AND s.chiusura_ns<=p.chiusura_ns
), tappe AS (
    SELECT o.object_id AS ordine,
           MAX(c.object_id) AS cliente,
           MIN(CASE WHEN e.event_type='place order' THEN e.event_time END) AS inserimento,
           MIN(CASE WHEN e.event_type='confirm order' THEN e.event_time END) AS conferma,
           MIN(CASE WHEN e.event_type='pay order' THEN e.event_time END) AS pagamento
    FROM prova p
    JOIN raw.eventi e ON e.run_id=p.run_id AND e.event_time<p.fine_log_utc
    JOIN raw.eventi_oggetti o ON o.run_id=e.run_id AND o.event_id=e.event_id AND o.qualifier='order'
    LEFT JOIN raw.eventi_oggetti c ON c.run_id=e.run_id AND c.event_id=e.event_id
        AND c.qualifier='customer' AND e.event_type='place order'
    WHERE e.event_type IN ('place order','confirm order','pay order')
    GROUP BY o.object_id
    HAVING COUNT(DISTINCT c.object_id)=1
)
INSERT INTO [#attesi]
SELECT s.run_id, s.ordine, t.cliente, p.fine_log_utc, t.inserimento, t.conferma, t.pagamento,
       s.prima, s.completa, s.previsti, s.consegnati, s.colli, s.tentativi, s.eccezioni
FROM stati s JOIN prova p ON p.run_id=s.run_id
JOIN tappe t ON t.ordine=s.ordine
WHERE s.rn=1
