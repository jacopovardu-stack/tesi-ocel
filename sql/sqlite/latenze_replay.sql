CREATE VIEW latenze_replay AS
SELECT run_id, percorso, posizione, evento, chiusura_ns,
       (invio_ns - pianificato_ns) / 1000000.0 AS ritardo_invio_ms,
       (ingresso_broker_ns - invio_ns) / 1000000.0 AS invio_a_broker_ms,
       (disponibile_broker_ns - ingresso_broker_ns - servizio_broker_ns - ritardo_trasporto_ns)
           / 1000000.0 AS coda_broker_ms,
       servizio_broker_ns / 1000000.0 AS servizio_broker_ms,
       (ricezione_ns - disponibile_broker_ns) / 1000000.0 AS disponibile_a_ricezione_ms,
       (pubblicazione_ns - ricezione_ns) / 1000000.0 AS ricezione_a_pubblicazione_ms,
       (pubblicazione_ns - invio_ns) / 1000000.0 AS invio_a_pubblicazione_ms,
       (pubblicazione_ns - pianificato_ns) / 1000000.0 AS pianificato_a_pubblicazione_ms,
       posizione_arrivo,
       ritardo_trasporto_ns / 1000000.0 AS ritardo_trasporto_ms,
       (inizio_elaborazione_ns - ricezione_ns) / 1000000.0 AS attesa_elaborazione_ms
FROM misure_latenza;
