# Acquisizione continua nel RAW relazionale

Il replay con `--raw` alimenta cinque tabelle in `LOGISTICS_DWH`.
Il produttore legge da `OCEL_SOURCE`. Il broker distribuisce i messaggi JSON
al consumer delle eccezioni e al consumer RAW. Il secondo salva i dati
in tabelle relazionali. Apache Hop potrà leggerle a frequenze diverse.

## Contenuto delle tabelle

Ogni chiave in tabella include anche `run_id`, che identifica il replay.
Gli identificativi OCEL conservano maiuscole e minuscole come nella sorgente.

| Tabella | Una riga per | Chiave oltre a run_id | Altri dati |
|---|---|---|---|
| `raw.eventi` | Evento | event_id | Tipo, ora storica, emissione, ingresso nel RAW, posizione nel broker |
| `raw.oggetti` | Oggetto osservato | object_id | Tipo e prima osservazione |
| `raw.eventi_oggetti` | Oggetto e ruolo in un evento | event_id, object_id, qualifier | Riferimenti a evento e oggetto |
| `raw.attributi_oggetti` | Variazione di un attributo | object_id, data_variazione, campo | Valore numerico oppure testuale, ora di acquisizione |
| `raw.relazioni_oggetti` | Legame diretto tra due oggetti | source_id, target_id, qualifier | Evento che documenta il legame, se disponibile, e ora di acquisizione |

Un evento può coinvolgere molti articoli e molti prodotti. Il semplice
fatto che compaiano nello stesso ordine non permette di abbinare ogni
articolo al prodotto giusto. Per le coppie si usa il legame esplicito OCEL.

## Avvio e verifica in SSMS

Con i [prerequisiti del replay](../README.md#avvio-rapido-su-windows) esegui

~~~powershell
.\.venv\Scripts\python.exe .\replay_distribuito.py --raw
~~~

Il terzo consumer crea lo [schema RAW](../sql/crea_raw.sql) al primo avvio.
Usa lo stesso archivio SQLite delle esecuzioni per conservare la numerazione
dei run. I due consumer della demo continuano a scrivere i risultati in SQLite.
I tempi di acquisizione sono UTC. Lo storico precaricato ha emission_time NULL.

Durante il replay esegui più volte in SSMS questa query, impostando
il numero di esecuzione stampato dal terminale.

~~~sql
USE LOGISTICS_DWH;
DECLARE @run_id bigint = 12;

SELECT e.event_id, e.event_time, e.ingestion_time, o.object_type, r.object_id, r.qualifier
FROM raw.eventi e
JOIN raw.eventi_oggetti r ON r.run_id = e.run_id AND r.event_id = e.event_id
JOIN raw.oggetti o ON o.run_id = r.run_id AND o.object_id = r.object_id
WHERE e.run_id = @run_id AND e.event_id = 'out_of_stock_i-886960';
~~~

Prima della chiusura delle 16:00 il risultato atteso comprende articolo,
prodotto e dipendente. Alla fine della demo il processo confronta con la
sorgente 18.809 eventi (18.789 precedenti e 20 nel tratto), 9.826 oggetti
e 131.672 associazioni evento-oggetto. Il controllo include anche 16.897
variazioni di attributi e 25.492 relazioni tra oggetti. Le prove precedenti
all'aggiunta delle ultime due tabelle conservano i risultati originali.
In caso di interruzione i dati già confermati restano
consultabili con il run_id della prova interrotta.

## Regole di acquisizione

Il produttore invia tutte le associazioni come triple ordinate di ID oggetto,
tipo e ruolo. Trasmette il precaricamento in blocchi da 500 eventi. Durante
il replay il consumer conferma ogni evento insieme agli oggetti e alle
associazioni in una singola transazione. Aggiorna il cursore dopo la scrittura.
Ignora i reinvii con gli stessi dati OCEL e segnala eventuali discordanze.

Il tempo storico, il tempo di emissione del replay e il tempo reale di
acquisizione sono distinti. Il precaricamento è escluso dalle misure di
latenza. I marcatori servono al controllo dei lotti. Il consumer RAW
attende tutti i messaggi anche se il marcatore finale arriva in anticipo.

Per una prova sull'intero log sono attesi 21.008 eventi di 11 tipi,
10.840 oggetti di 6 tipi e 147.463 associazioni evento-oggetto.
Per la demo confrontare solo il prefisso e le due finestre riprodotte
con la sorgente allo stesso taglio. Confrontare anche le chiavi e i ruoli.

## Disponibilità storica

Il produttore allega al messaggio dell'evento i legami documentati e gli
attributi già disponibili alla prima osservazione dell'oggetto. Il consumer
salva questi dati nella stessa transazione dell'evento. Per esempio,
`create_p-660999` porta il peso del collo e quattro legami diretti.
Nelle due ore della demo si aggiungono 13 attributi e 24 legami allo storico.

Le variazioni successive alla prima osservazione viaggiano come aggiornamenti
tecnici al loro orario, senza aumentare il numero di eventi logistici.
Le 100 variazioni autonome dei prodotti anteriori alle 15:00 UTC viaggiano
con il marcatore di fine precaricamento e mantengono le date originali.

Per gli attributi, le 10.840 righe iniziali del 1970 con campo nullo
identificano gli oggetti. Il consumer registra l'oggetto alla prima
osservazione. Le 18.604 variazioni di prezzo, peso o ruolo diventano
visibili quando sono stati osservati sia l'oggetto sia la variazione.
Conservare il timestamp originale con il suo offset e confrontare gli
istanti in UTC. Un aggiornamento può avvenire tra due eventi logistici.

I 28.391 legami di `object_object` sono privi di timestamp. Come regola
sperimentale, rendere visibile ogni coppia solo quando un evento già
ricevuto documenta entrambi gli oggetti nei ruoli attesi. L'evento indica
quando il legame è osservabile, non la data effettiva di creazione.

| Evento usato come evidenza | Legami verificati nel log completo | Coppie |
|---|---|---:|
| Inserimento ordine | places, comprises | 9.659 |
| Prelievo articolo | is a | 7.659 |
| Preparazione collo | contains, packed by | 8.787 |
| Spedizione collo | shipped by, forwarded by con ruolo esplicito | 2.256 |

In 78 spedizioni lo stesso dipendente ha entrambi i ruoli, `forwarder`
e `shipper`. Conservando il ruolo nella chiave si distinguono i due legami.
In totale 28.361 coppie qualificate hanno un evento di evidenza.
Restano 30 assegnazioni commerciali senza distinzione osservabile tra
referente primario e secondario. Rimangono in OCEL_SOURCE per il consuntivo
finale e sono escluse dal replay operativo.
