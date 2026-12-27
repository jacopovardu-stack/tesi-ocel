# Piattaforma dati per la logistica distributiva

**Quanto prima si può segnalare una consegna fallita rispetto all'aggiornamento periodico di un ordine?** Il prototipo riproduce un log logistico e misura quando i due aggiornamenti diventano visibili in SQL Server.

L'ordine `o-991728` mostra perché la distinzione conta. Alle 15:48:17 UTC fallisce la consegna del secondo collo. Alle 15:58:52 la consegna riesce. Alle 16:00 il lotto registra entrambi gli eventi, ma chi consulta solo lo stato dell'ordine vede già due articoli consegnati su due. Il registro event-driven permette di seguire l'eccezione mentre è aperta.

Progetto di tesi di Jacopo Ardu, laurea magistrale LM-31 in Ingegneria Gestionale.

Per seguire un ordine dalla sorgente fino alle tabelle operative e capire le scelte di progetto, leggi [Dal tentativo fallito al consuntivo](docs/architettura.md).

I [risultati sperimentali del replay](docs/risultati-replay.md) mostrano quanto cambia l'anticipo degli avvisi al variare della finestra, del carico sul broker e dell'ordine di arrivo.

## Come funziona

Il produttore legge `OCEL_SOURCE` e invia gli eventi a un broker HTTP locale. Con `--raw` un unico consumer acquisisce i dati e aggiorna le tabelle operative (OPS). Un secondo consumer legge gli stessi messaggi per il confronto micro-batch. Entrambi scrivono in `LOGISTICS_DWH` e girano sullo stesso PC.

| Percorso | Quando scrive | Cosa conserva |
| --- | --- | --- |
| [RAW](docs/modello-raw.md) | Per ogni evento in sequenza | Evento, oggetti coinvolti e relativi legami |
| [OPS](sql/crea_ops.sql) | Dopo il commit RAW di un evento rilevante | Un episodio per collo o articolo, aggiornato fino alla chiusura |
| [Registro event-driven](docs/replay-distribuito.md) | Quando si apre o si chiude un'eccezione di consegna | Un movimento per ordine e collo |
| [Micro-batch](docs/replay-distribuito.md) | Quando la finestra oraria è completa | Tutti gli eventi del lotto e lo stato degli ordini modificati |

Il [consuntivo batch](docs/consuntivo.md) si avvia separatamente. Legge lo storico di `OCEL_SOURCE` e ricostruisce una riga per ordine, anche a replay fermo.

## Avvio rapido su Windows

La configurazione provata usa Python 3.14, SQL Server 2025 Standard Developer su `tcp:127.0.0.1,1433`, autenticazione Windows e Microsoft ODBC Driver 18 for SQL Server. Per le query usa SQL Server Management Studio (SSMS).

### Prima configurazione

Apri PowerShell nella radice del progetto.

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
New-Item -ItemType Directory -Force data
```

1. Scarica il dataset simulato [Order Management OCEL 2.0, versione v3](https://doi.org/10.5281/zenodo.18373906) di Benedikt Knopp e Wil M. P. van der Aalst. Salva il file SQLite in `data/order-management.sqlite`.
2. In SSMS esegui [crea_database.sql](sql/crea_database.sql). Alla prima importazione lo schema `dbo` di `OCEL_SOURCE` deve essere vuoto.
3. In PowerShell avvia l'importazione.

```powershell
.\.venv\Scripts\python.exe .\importa_ocel.py
```

Lo script legge il file originale in sola lettura e confronta le 258.171 righe delle 23 tabelle prima del commit. Se la copia esiste già, ne verifica il contenuto. Il log completo comprende 21.008 eventi di 11 tipi e 2.000 ordini.

### Avviare la dimostrazione

```powershell
.\.venv\Scripts\python.exe .\replay_distribuito.py --raw
```

Il replay riproduce due ore del 20 febbraio 2024, dalle 15:00 alle 17:00 UTC, in circa un minuto oltre al precaricamento e ai controlli. Senza `--raw` si esegue il confronto tra registro event-driven e micro-batch senza alimentare RAW e OPS.

In SSMS apri `LOGISTICS_DWH` e segui la [prova sull'ordine o-991728](docs/replay-distribuito.md#osservare-la-prova-in-ssms). Il `run_id` stampato a terminale identifica la stessa prova negli schemi `raw`, `ops` e `replay`. Il controllo deve riconciliare **20 eventi, 1.807 stati finali e 8 movimenti di eccezione**. Includendo lo storico precaricato, OPS deve contenere 191 episodi di consegna e 1.433 indisponibilità.

### Calcolare il consuntivo

```powershell
.\.venv\Scripts\python.exe .\consuntivo_ocel.py
```

Il risultato completo comprende 2.000 ordini nello schema `batch`. Per confrontarlo con la prima finestra usa il [consuntivo alle 16:00 UTC](docs/consuntivo.md).

## Preparare il modello analitico

Con la sorgente già importata, dalla radice del progetto esegui in PowerShell

```powershell
.\.venv\Scripts\python.exe -u collaudo_dwh.py
```

La connessione usa autenticazione Windows e TCP locale. La porta predefinita è 1433
(`OCEL_PORTA`). Il valore predefinito di `OCEL_SPN` è `MSSQLSvc/<nome PC>:<porta>`.
Il certificato è accettato senza validazione esclusivamente per lo sviluppo locale.

1. Il comando confronta le 23 tabelle di OCEL_SOURCE con SQLite in sola lettura.
2. Avvia un nuovo replay RAW di due ore storiche, con finestre da 60 minuti e velocità 2.
   La tabella `replay.configurazioni` registra finestra, modalità RAW, replica, protocollo,
   porta, autenticazione, cifratura, commit disponibile e impronta dei file Python e SQL
   e delle dipendenze dichiarate. Per numerare le ripetizioni usa `--replica N`.
3. Dopo la chiusura del replay ricostruisce gli ordini alle 16 e alle 17 UTC del 20 febbraio 2024.
   Combina l'ultimo stato micro-batch per ordine con cliente, inserimento, conferma e pagamento
   dal RAW. Il limite temporale è esclusivo. Confronta i campi condivisi con il consuntivo
   indipendente calcolato allo stesso taglio. La vista `batch.ultimo_consuntivo_ordini`
   segue il consuntivo più recente, quindi dopo questa prova mostra il taglio delle 17.
4. Registra gli abbinamenti in `dwh.verifiche_ordini` e pubblica il solo stato finale
   in `dwh.FactOrdini`, con chiave (run_id, ordine). Filtrare sempre per run_id.
   Il calendario copre il 2023 e il 2024. Un errore di riconciliazione annulla la transazione
   di caricamento e conserva il replay già completato.

Per riprendere il caricamento aggiungi `--riprendi N` con il numero del replay RAW completato
dotato dei nuovi metadati. I consuntivi già associati vengono riutilizzati e la fact esistente
viene confrontata senza sovrascriverla. Senza questa opzione ogni avvio crea una nuova prova.

Il comando `.\.venv\Scripts\python.exe test_dwh.py` verifica la logica in memoria
sul dataset v3, senza collegarsi a SQL Server. Per il caricamento operativo usare il [workflow Apache Hop e SQL Server](hop/README.md).

## Struttura del progetto

I comandi si trovano nella radice. La cartella [ocel](ocel/) contiene il broker, il motore degli ordini e la gestione del RAW. In [sql](sql/) si trovano gli script per SQL Server e la [verifica indipendente](sql/sqlite/verifica_replay.sql), che usa SQLite in memoria senza creare file.
