# Replay di eventi logistici con OCEL 2.0

Prototipo per la tesi LM-31 sulla logistica distributiva. Confronta la latenza
di pubblicazione e le scritture necessarie per aggiornare lo stato degli ordini
multi-collo e gestire le eccezioni di consegna.

## Obiettivo

Voglio misurare quanto tempo passa da un evento di consegna a quando diventa
visibile il nuovo stato di un ordine distribuito su più colli.

## Dataset

L'esperimento usa il file `order-management.sqlite` del dataset simulato
Order Management OCEL 2.0, versione v3, di Benedikt Knopp e Wil M. P. van der Aalst.
[Dataset su Zenodo](https://doi.org/10.5281/zenodo.18373906)

## Avvio rapido su Windows

La configurazione di riferimento usa Python 3.14, disponibile come `python`
nel terminale. Gli script usano la libreria standard di Python e la finestra
grafica usa Tkinter.

1. Dalla radice della repository, crea l'ambiente e la cartella dei dati.

   ```powershell
   python -m venv .venv
   New-Item -ItemType Directory -Force data
   ```

2. Salva il file SQLite della versione 3 del dataset in `data/order-management.sqlite`.
   Il prototipo legge il file in sola lettura.
3. Avvia la demo e premi **Avvia replay**. In circa 1 minuto e 36 secondi, vedrai
   gli avvisi comparire durante le finestre e gli eventi del registro essere
   scritti in due lotti. I risultati si aprono con un client SQLite dal file
   `output_demo_sqlite/replay_flusso.sqlite`.

   ```powershell
   .\Avvia_demo_SQL.cmd --flusso
   ```

Per vedere anche lo stato calcolato di un ordine su due colli, esegui il caso
`o-990018` dal terminale. Mostra il passaggio da quattro articoli su cinque
consegnati all'apertura dell'eccezione e al completamento dell'ordine.

```powershell
.\.venv\Scripts\python.exe .\demo_replay_ocel.py --senza-attese
```

## Esperimento

Il replay riproduce la stessa sequenza di eventi in modalità event-driven e
micro-batch. Verifica gli stati finali con un calcolo storico indipendente sullo
stesso file SQLite e controlla i passaggi dell'ordine `o-990018`.

Sul log completo di 21.008 eventi, il ricalcolo SQL conferma 2.000 stati
finali e 1.570 movimenti del registro delle eccezioni.

| Risultato | File |
| --- | --- |
| Confronto della persistenza event-driven, micro-batch e ibrida | [Benchmark_architettura_ibrida_OCEL_riprodotto.json](Benchmark_architettura_ibrida_OCEL_riprodotto.json) |
| Verifiche di ripartenza, riordino e reinvio degli eventi | [Collaudo_pipeline_ibrida_OCEL.json](Collaudo_pipeline_ibrida_OCEL.json) |
| Latenze osservate da un lettore SQLite sul caso `o-990018` | [Misure_latenza_reale_OCEL.json](Misure_latenza_reale_OCEL.json) |

## Esecuzione del replay

I comandi partono dalla radice del progetto.

```powershell
.\.venv\Scripts\python.exe .\replay_ocel.py --clock virtuale --fattore 60 --finestra-secondi 60 --output .\prova-replay-60s
```

Il comando produce un CSV per modalità e un riepilogo JSON. La directory di
output deve essere nuova. Le tre misure temporali sono il timestamp storico,
l'istante di emissione sul clock del replay e quello di pubblicazione. Nel
micro-batch è visibile l'ultimo stato di ogni ordine per finestra. Un'eccezione
che si apre e si chiude nella stessa finestra può quindi sparire dalla vista
dello stato corrente.

Il clock virtuale esegue tutto il dataset senza attendere l'emissione dei singoli
eventi. Le latenze rappresentano i ritardi introdotti dalle regole di pubblicazione.
Con `--clock reale` le due modalità attendono i rispettivi istanti di emissione
sul clock monotono. A 60× l'orizzonte è di circa sette giorni per modalità.

## Benchmark di persistenza SQLite

```powershell
.\.venv\Scripts\python.exe .\benchmark_ocel.py --fattore 60 --finestre-secondi 60 300 --ripetizioni 5 --output .\prova-benchmark-ibrido.json
```

| Modalità | Stato corrente dell'ordine | Registro delle eccezioni |
| --- | --- | --- |
| Event-driven | Aggiornamento a ogni evento rilevante | Apertura e chiusura immediatamente visibili |
| Micro-batch | Ultimo stato per ordine a chiusura finestra | Tutte le aperture e le chiusure visibili a chiusura finestra |
| Ibrida | Ultimo stato per ordine a chiusura finestra | Apertura e chiusura immediatamente visibili |

Il registro conserva un'apertura per il primo tentativo fallito di ogni episodio
ordine-collo e una chiusura alla consegna. Per ogni prova il benchmark rilegge
stati e registro dopo il checkpoint e verifica la corrispondenza con i risultati
SQL. Il p95 virtuale è calcolato con il metodo del rango più vicino sul ritardo
fra emissione e visibilità. Le finestre sono chiuse a sinistra e aperte a destra.
`--fase-secondi` sposta i confini rispetto al primo evento.

Il tempo reale e il tempo CPU misurano scritture e checkpoint finale su un
database SQLite nuovo con WAL e `synchronous=FULL`. Le transazioni sono già
preparate all'avvio del cronometro. Il JSON include anche la dimensione del WAL
prima del checkpoint. Ogni prova usa un database temporaneo dedicato.

Per ripetere il confronto della sola persistenza degli stati, usa `--solo-stati`.

```powershell
.\.venv\Scripts\python.exe .\benchmark_ocel.py --solo-stati --fattore 60 --finestre-secondi 5 60 300 --ripetizioni 4 --output .\prova-benchmark-stati.json
```

## Pipeline ibrida con ripartenza e verifica SQL

Per il collaudo end-to-end, `pipeline_ocel.py` acquisisce gli eventi in un database
operativo distinto dal file OCEL. Pubblica i movimenti del registro per evento e
gli stati correnti a fine finestra. Il database conserva la posizione elaborata
e gli ordini in attesa di pubblicazione. Al riavvio il motore ricostruisce le
proprie strutture in memoria rileggendo soltanto il prefisso già confermato.

```powershell
$operativo = Join-Path $env:TEMP 'tesi-ocel-operativo.sqlite'
.\.venv\Scripts\python.exe .\pipeline_ocel.py --operativo $operativo
.\.venv\Scripts\python.exe .\pipeline_ocel.py --operativo $operativo --riconcilia
```

Rilancia il primo comando con lo stesso database e i medesimi parametri per
riprendere dopo un arresto. Il taglio del registro è l’ultima posizione elaborata.
Il taglio degli stati è la posizione alla chiusura dell’ultima finestra pubblicata.
La riconciliazione legge entrambi in una sola transazione di lettura e ricava i
legami dalle aperture di ordine e creazioni di collo disponibili a ciascun taglio.
Al termine confronta anche tutti gli stati e i movimenti con il riferimento SQL
sul file OCEL originale.

Per ripetere il collaudo completo, usa un Python con SQLite 3.51.3 o successivo,
oppure con un backport della [correzione WAL](https://www.sqlite.org/wal.html#the_wal_reset_bug).
Sulle versioni precedenti la pipeline usa il journal tradizionale. Il collaudo
concorrente usa WAL e crea database temporanei distinti per la prova ordinata
e quella con arresti, riordino e reinvio.

```powershell
python -c "import sqlite3; print(sqlite3.sqlite_version)"
python .\collaudo_pipeline_ocel.py --output .\prova-collaudo-pipeline.json
```

Il collaudo usa il clock virtuale a 60×. Nel caso perturbato la creazione di un
collo arriva dopo la sua consegna. L'archivio conserva gli eventi ricevuti durante
il vuoto di sequenza e il motore li applica quando arriva la posizione mancante.
La prova presuppone che la sorgente fornisca una sequenza completa e stabile.
I p95 nel JSON misurano il ritardo virtuale dall'emissione o dall'ingresso. Il
tempo dell'esecuzione riguarda l'elaborazione locale a clock virtuale.

In `Collaudo_pipeline_ibrida_OCEL.json` entrambe le prove terminano con 2.000 stati
e 1.570 movimenti coincidenti con SQL. Nel caso perturbato il p95 delle aperture
resta a zero e lo specifico avviso per `o-990018` aspetta 1.430,67 secondi virtuali
dall'ingresso. Il ritardo del singolo avviso mostra l'effetto del vuoto di sequenza.

## Misura su clock reale con un lettore SQLite

`misura_latenza_reale_ocel.py` precarica gli eventi precedenti al tentativo fallito di
`o-990018` e parte dallo stato in cui sono consegnati quattro articoli su cinque.
In ogni prova riproduce lo stesso tratto fino alla consegna finale. La sequenza
rispetta l'ordine del log ed è compressa tra 100 e 600 ms nella stessa finestra
reale da un secondo. Una connessione in sola lettura osserva quando compaiono
apertura, chiusura e ordine completo. La durata parte all'ingresso del relativo
evento nella pipeline e termina alla prima lettura del risultato. Comprende
quindi anche l'attesa della successiva interrogazione del lettore.

```powershell
python .\misura_latenza_reale_ocel.py --ripetizioni 10 --output .\prova-latenza-reale.json
```

La prova usa SQLite in WAL con `synchronous=FULL` e richiede una versione SQLite
con la correzione WAL. `Misure_latenza_reale_OCEL.json` contiene le misure di ogni
replica e il massimo intervallo tra due letture. Ogni replica termina con la
riconciliazione SQL. La finestra e gli intervalli sono parametri di questo test
su un solo host.

## Dimostrazione dell'ordine su due colli

Su Windows, avvia `Avvia_demo_replay.cmd` con un doppio clic. Da PowerShell nella
cartella del progetto, usa invece il comando seguente.

```powershell
.\.venv\Scripts\python.exe .\demo_replay_ocel.py
```

La demo legge `data/order-management.sqlite`, esegue il replay e confronta gli
esiti con SQL. A schermo segue tre eventi dell'ordine `o-990018` e mostra quando
micro-batch e ibrido pubblicano lo stato dell'ordine e il registro delle eccezioni.
I ritardi stampati sono quelli del clock virtuale a 60×, con finestre da 60 secondi.
Per il colloquio, la proiezione comprime di quattro volte le attese e salta i giorni
tra i tre eventi. Il file SQLite viene aperto in sola lettura.

Usa `--passo-passo` per premere Invio prima di ciascun evento, oppure
`--senza-attese` per ottenere subito tutto il riepilogo.

## Dimostrazione grafica con scritture SQLite

Su Windows fai doppio clic su `Avvia_demo_SQL.cmd` e premi **Avvia replay**.
Ogni avvio crea un database in `output_demo_sqlite`, con le tabelle
`stato_event_driven` e `stato_micro_batch`. A sinistra lo stato viene scritto
all'emissione dell'evento. A destra la scrittura avviene a chiusura finestra,
con un solo stato per ordine per finestra. La demo mostra anche le chiusure
senza righe per l'ordine selezionato e indica quante finestre intermedie salta
a schermo. Le tabelle vengono rilette da SQLite dopo il commit.

Scegli **Finestre diverse** per l'ordine `o-990018` o **Stessa finestra** per
`o-991728`. Nel secondo caso l'eccezione si apre e si chiude nella stessa
finestra virtuale. L'event-driven mostra entrambi i cambiamenti e il
micro-batch scrive lo stato completo a fine finestra. Con **Pausa** puoi fermarti
dopo l'apertura e con **Copia percorso** puoi aprire direttamente il database.

Il timestamp storico è in UTC. **Visibile a T** usa il clock virtuale dal
primo evento dell'intero log, come `emissione_clock_ns` e `visibilita_clock_ns`
in SQLite. `emissione_replay_s` e `visibilita_replay_s` usano come origine il
primo evento mostrato. Il ritardo è la differenza tra visibilità ed emissione.
`scrittura_utc` è l'ora a cui la demo esegue l'INSERT. Il confronto usa finestre
di 60 secondi virtuali, con attese accorciate per la presentazione.

```sql
SELECT * FROM stato_event_driven ORDER BY visibilita_replay_s;
SELECT * FROM stato_micro_batch ORDER BY visibilita_replay_s;
```

### Flusso a finestre di 60 secondi

Premi **Flusso 60 s** nella demo grafica o aprilo direttamente da PowerShell.

```powershell
.\Avvia_demo_SQL.cmd --flusso
```

La finestra riproduce i 20 eventi del log dalle 15:00 alle 17:00 UTC del
20 febbraio 2024. Un'ora storica equivale a 60 secondi sul clock del replay.
La visualizzazione scorre a 1,25× rispetto a quel clock. Ogni finestra dura
48 secondi a schermo e la demo completa circa 1 minuto e 36 secondi. Usa
`--velocita-schermo 1` per impiegare 60 secondi a schermo per finestra.

L'orologio mostra l'ora raggiunta nel log e il contatore indica quanti eventi
attendono la chiusura della finestra. **Log UTC** riporta l'ora originale di
ciascun evento e **Visibile UTC** l'ora di pubblicazione sullo stesso orologio
storico. La barra avanza sul clock del replay. **Pausa** ferma la riproduzione.

Il replay mostra due usi dello stesso flusso. **Event-driven · Avvisi** registra
subito un avviso in `eventi_event_driven` per ogni articolo esaurito e ogni
tentativo di consegna fallito che apre un'eccezione. I tentativi successivi dello
stesso episodio restano nel registro periodico. Il motore ricostruisce gli
episodi a partire dagli eventi storici precedenti al segmento mostrato.
**Micro-batch · Registro** scrive tutti gli eventi della finestra in
`eventi_micro_batch`, in una sola transazione a fine ora.

La prima finestra genera quattro avvisi. Tre riguardano articoli esauriti e uno
il tentativo fallito del collo `p-660995` alle 15:48:17 UTC. Il lotto delle 16:00
contiene 13 eventi, tra cui la successiva consegna riuscita dello stesso collo
e un sollecito di pagamento. Il secondo lotto contiene 7 eventi.

La colonna `numero_transazione` permette di verificare i gruppi. `storico_utc`
è il tempo dell'evento, `emissione_replay_ns` e `visibilita_replay_ns` sono tempi
dal principio del tratto riprodotto e `scrittura_utc` è l'ora effettiva usata per
registrare la scrittura SQLite. Le griglie rileggono le righe confermate e
mostrano in basso l'ora dell'ultima scrittura.

La modalità **Flusso 60 s** scrive sempre in `output_demo_sqlite/replay_flusso.sqlite`.
Ogni avvio registra una riga in `esecuzioni_replay` con un nuovo `run_id`,
gli orari, `velocita_schermo`, la regola di avviso e lo stato dell'esecuzione.
Il fattore del replay e la durata della finestra sono parametri sperimentali
distinti dalla velocità di visualizzazione. Le tabelle degli
eventi conservano le righe delle diverse prove, mentre la finestra mostra
quelle dell'esecuzione indicata in basso. In DBeaver basta una connessione
**SQLite** al percorso dell'archivio riportato nella finestra.

Fai doppio clic su una tabella e apri la scheda **Dati**. Premi **F5** per
aggiornare la griglia dopo una scrittura. Nell'editor SQL, **Ctrl+Invio** esegue
la query sotto il cursore. La vista `confronto_avvisi` mostra l'avviso appena è
confermato. `scrittura_lotto_utc` si valorizza al commit del micro-batch.

```sql
SELECT * FROM esecuzioni_replay ORDER BY run_id DESC;

SELECT * FROM confronto_avvisi
WHERE run_id = (SELECT MAX(run_id) FROM esecuzioni_replay)
ORDER BY scrittura_avviso_utc;

SELECT run_id, numero_transazione, COUNT(*) AS eventi
FROM eventi_micro_batch
GROUP BY run_id, numero_transazione
ORDER BY run_id DESC, numero_transazione;
```
