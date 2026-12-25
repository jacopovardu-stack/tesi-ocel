"""Query e viste SQLite per il confronto con il riferimento OCEL."""


# Riferimento a consuntivo. Usa le relazioni statiche OCEL: il replay ricava
# invece gli articoli e le associazioni dai singoli eventi man mano che arrivano.
RIFERIMENTO_SQL = """
WITH consegne AS (
    SELECT r.ocel_object_id AS collo, MIN(e.ocel_time) AS prima_consegna
    FROM event_packagedelivered e
    JOIN event_object r ON r.ocel_event_id = e.ocel_id
    WHERE r.ocel_qualifier = 'shipped package'
    GROUP BY r.ocel_object_id
),
fallimenti AS (
    SELECT r.ocel_object_id AS collo, COUNT(*) AS tentativi,
           MAX(e.ocel_time) AS ultimo_fallimento
    FROM event_faileddelivery e
    JOIN event_object r ON r.ocel_event_id = e.ocel_id
    WHERE r.ocel_qualifier = 'shipped package'
    GROUP BY r.ocel_object_id
),
articoli AS (
    SELECT a.ocel_source_id AS ordine, a.ocel_target_id AS articolo,
           c.ocel_source_id AS collo, d.prima_consegna
    FROM object_object a
    LEFT JOIN object_object c
        ON c.ocel_target_id = a.ocel_target_id AND c.ocel_qualifier = 'contains'
    LEFT JOIN consegne d ON d.collo = c.ocel_source_id
    WHERE a.ocel_qualifier = 'comprises'
),
colli_per_ordine AS (
    SELECT DISTINCT ordine, collo FROM articoli WHERE collo IS NOT NULL
),
eccezioni_per_ordine AS (
    SELECT c.ordine, SUM(f.tentativi) AS tentativi,
           SUM(CASE WHEN d.prima_consegna IS NULL OR f.ultimo_fallimento > d.prima_consegna
                    THEN 1 ELSE 0 END) AS eccezioni
    FROM colli_per_ordine c
    JOIN fallimenti f ON f.collo = c.collo
    LEFT JOIN consegne d ON d.collo = c.collo
    GROUP BY c.ordine
)
SELECT a.ordine, COUNT(*) AS previsti, COUNT(a.prima_consegna) AS consegnati,
       COUNT(DISTINCT a.collo) AS colli, MIN(a.prima_consegna),
       CASE WHEN COUNT(*) = COUNT(a.prima_consegna) THEN MAX(a.prima_consegna) END,
       COALESCE(f.tentativi, 0), COALESCE(f.eccezioni, 0)
FROM articoli a
LEFT JOIN eccezioni_per_ordine f ON f.ordine = a.ordine
GROUP BY a.ordine, f.tentativi, f.eccezioni
ORDER BY a.ordine
"""


# Le relazioni statiche OCEL collegano colli e ordini. La sequenza SQL apre
# un'eccezione al primo fallimento della serie e la chiude alla consegna.
REGISTRO_SQL = """
WITH esiti AS (
    SELECT ocel_id AS evento, ocel_time AS storico, 'apertura' AS movimento
    FROM event_faileddelivery
    UNION ALL
    SELECT ocel_id, ocel_time, 'chiusura' FROM event_packagedelivered
), sequenza AS (
    SELECT e.*, r.ocel_object_id AS collo,
           LAG(e.movimento) OVER (
               PARTITION BY r.ocel_object_id
               ORDER BY julianday(e.storico), e.movimento, e.evento
           ) AS precedente
    FROM esiti e JOIN event_object r ON r.ocel_event_id = e.evento
    WHERE r.ocel_qualifier = 'shipped package'
), colli_ordini AS (
    SELECT DISTINCT c.ocel_source_id AS collo, a.ocel_source_id AS ordine
    FROM object_object c JOIN object_object a ON a.ocel_target_id = c.ocel_target_id
    WHERE c.ocel_qualifier = 'contains' AND a.ocel_qualifier = 'comprises'
)
SELECT s.evento, c.ordine, s.collo, s.movimento
FROM sequenza s JOIN colli_ordini c ON c.collo = s.collo
WHERE (s.movimento = 'apertura' AND s.precedente IS NOT 'apertura')
   OR (s.movimento = 'chiusura' AND s.precedente = 'apertura')
"""

# Le query di riferimento operano sul prefisso acquisito senza leggere le
# transizioni del motore. I legami diventano disponibili agli eventi che li creano.
SCHEMA_RIFERIMENTO = """
CREATE TABLE archivio (
    posizione INTEGER PRIMARY KEY, evento TEXT, tipo TEXT, storico TEXT,
    oggetto TEXT, articoli TEXT
);
CREATE TABLE taglio (posizione INTEGER NOT NULL);
INSERT INTO taglio VALUES (0);
CREATE VIEW visibili AS
    SELECT * FROM archivio WHERE posizione <= (SELECT posizione FROM taglio);
CREATE VIEW object_object AS
    SELECT DISTINCT v.oggetto AS ocel_source_id, a.value AS ocel_target_id,
           CASE v.tipo WHEN 'place order' THEN 'comprises' ELSE 'contains' END AS ocel_qualifier
    FROM visibili v, json_each(v.articoli) a
    WHERE v.tipo IN ('place order', 'create package');
CREATE VIEW event_object AS
    SELECT evento AS ocel_event_id, oggetto AS ocel_object_id, 'shipped package' AS ocel_qualifier
    FROM visibili WHERE tipo IN ('failed delivery', 'package delivered');
CREATE VIEW event_packagedelivered AS
    SELECT evento AS ocel_id, storico AS ocel_time FROM visibili WHERE tipo = 'package delivered';
CREATE VIEW event_faileddelivery AS
    SELECT evento AS ocel_id, storico AS ocel_time FROM visibili WHERE tipo = 'failed delivery';
"""
