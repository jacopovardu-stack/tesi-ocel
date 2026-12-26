# Acquisizione continua nel RAW

Quando un articolo risulta esaurito, il consumer event-driven salva l'evento nel RAW. Subito dopo il commit apre un episodio in `ops.indisponibilita_articoli`. Il micro-batch registra lo stesso evento alla chiusura della finestra.

Dopo la [configurazione iniziale](../README.md#avvio-rapido-su-windows), avvia il replay con RAW e OPS.

```powershell
.\.venv\Scripts\python.exe .\replay_distribuito.py --raw
```

## Verifica in SSMS

Apri `LOGISTICS_DWH` dopo il precaricamento e ripeti la query con **F5**. Il blocco seleziona l'ultimo replay avviato. Se hai avviato più prove, assegna a `@run_id` il numero della prova con `--raw` indicato dal terminale.

```sql
USE LOGISTICS_DWH;
DECLARE @run_id bigint = (SELECT MAX(run_id) FROM replay.esecuzioni_distribuite);

SELECT COUNT(*) AS totale, COUNT(*) - COUNT(emission_time) AS precaricati,
       COUNT(emission_time) AS eventi_replay
FROM raw.eventi
WHERE run_id = @run_id;

SELECT e.event_id, e.event_time, e.emission_time, e.ingestion_time,
       o.object_type, r.object_id, r.qualifier
FROM raw.eventi e
JOIN raw.eventi_oggetti r ON r.run_id = e.run_id AND r.event_id = e.event_id
JOIN raw.oggetti o ON o.run_id = r.run_id AND o.object_id = r.object_id
WHERE e.run_id = @run_id AND e.event_id = 'out_of_stock_i-886960';
```

La prima query distingue i 18.789 eventi precaricati, con `emission_time` nullo, dai 20 emessi durante la prova. La seconda restituisce tre righe già prima delle 16:00 UTC del log. Articolo, prodotto e dipendente partecipano allo stesso evento.

`event_time` indica quando si è verificato l'evento nel log. `emission_time` e `ingestion_time` indicano rispettivamente l'invio del produttore e l'inserimento in SQL Server durante la prova. Sottrarre la data storica dalla data di inserimento non misura la latenza.

## Le cinque tabelle

Il replay prepara lo [schema RAW](../sql/crea_raw.sql) e le [procedure OPS](../sql/crea_ops.sql) prima di avviare i processi. Il `run_id` fa parte delle chiavi e collega ogni riga alla prova registrata in `replay.esecuzioni_distribuite`. Le query che uniscono le tabelle devono includerlo per evitare di mescolare prove diverse.

| Tabella | Cosa rappresenta una riga | Righe alle 17:00 UTC |
| --- | --- | ---: |
| `raw.eventi` | Un evento del log | 18.809 |
| `raw.oggetti` | Un oggetto osservato almeno una volta | 9.826 |
| `raw.eventi_oggetti` | Il ruolo di un oggetto in un evento | 131.672 |
| `raw.attributi_oggetti` | Una variazione di prezzo, peso o ruolo | 16.897 |
| `raw.relazioni_oggetti` | Un legame diretto tra due oggetti con un ruolo specifico | 25.492 |

Questi conteggi includono lo storico precedente alle 15:00 e le due ore riprodotte. Il log completo contiene 21.008 eventi, 10.840 oggetti di 6 tipi e 147.463 associazioni evento-oggetto.

Il consumer precarica lo storico in blocchi da 500 eventi e ricostruisce gli episodi OPS prima della prova. Durante il replay attende eventuali messaggi mancanti prima di salvare gli eventi successivi, anche se riguardano altri ordini. Se riceve di nuovo lo stesso identificativo, controlla il contenuto e segnala eventuali differenze.

Il primo commit salva l'evento e i suoi legami. Il secondo conferma insieme le eventuali modifiche a OPS, i movimenti di consegna e la posizione del consumer. In caso di deadlock SQL Server nella seconda fase il consumer la ritenta una volta. Se la prova si interrompe tra i due commit, il RAW rimane consultabile e può essere più avanti di OPS. Il broker in memoria non consente la ripresa automatica dopo l'arresto.

## Quando diventano visibili attributi e legami?

Il replay deve evitare di anticipare informazioni che nella sequenza storica non erano ancora disponibili. Per esempio, un ordine può contenere più articoli e più prodotti. La sola presenza nell'ordine non permette di stabilire quale prodotto corrisponda a ciascun articolo.

**Attributi.** Le 10.840 righe iniziali del 1970 con campo nullo identificano gli oggetti. Per le 18.604 variazioni del log completo il produttore aspetta che siano osservabili sia l'oggetto sia la variazione. I valori già disponibili viaggiano con la prima osservazione. Quelli successivi arrivano come aggiornamenti separati e non aumentano il conteggio degli eventi logistici. Le 100 variazioni autonome dei prodotti anteriori alle 15:00 viaggiano con il marcatore di fine precaricamento.

**Relazioni.** I 28.391 legami di `object_object` non hanno una data. Il prototipo usa il legame esplicito OCEL e lo rende visibile al primo evento che documenta i due oggetti nei ruoli attesi. Questa regola sperimentale stabilisce quando il sistema può osservare il legame. La data effettiva di creazione resta sconosciuta.

| Evento usato come evidenza | Legami verificati nel log completo | Coppie |
|---|---|---:|
| Inserimento ordine | places, comprises | 9.659 |
| Prelievo articolo | is a | 7.659 |
| Preparazione collo | contains, packed by | 8.787 |
| Spedizione collo | shipped by, forwarded by con ruolo esplicito | 2.256 |

Nel log completo 28.361 legami hanno un evento di riferimento. In 78 spedizioni lo stesso dipendente è sia `forwarder` sia `shipper`. Il ruolo nella chiave permette di distinguere i due legami. Le 30 assegnazioni commerciali per cui gli eventi non distinguono il referente primario dal secondario restano in `OCEL_SOURCE` e sono escluse dal replay.

Nelle due ore della prova si aggiungono 13 variazioni di attributi e 24 legami. Per esempio, `create_p-660999` porta il peso del collo e quattro legami diretti.
