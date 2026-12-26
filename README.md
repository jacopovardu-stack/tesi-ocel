# Piattaforma dati per la logistica distributiva

**Quanto prima si può segnalare una consegna fallita rispetto all'aggiornamento periodico di un ordine?** Il prototipo riproduce un log logistico e misura quando i due aggiornamenti diventano visibili in SQL Server.

L'ordine `o-991728` mostra perché la distinzione conta. Alle 15:48:17 UTC fallisce la consegna del secondo collo. Alle 15:58:52 la consegna riesce. Alle 16:00 il lotto registra entrambi gli eventi, ma chi consulta solo lo stato dell'ordine vede già due articoli consegnati su due. Il registro event-driven permette di seguire l'eccezione mentre è aperta.

Progetto di tesi di Jacopo Ardu, laurea magistrale LM-31 in Ingegneria Gestionale.

## Come funziona

Il produttore legge `OCEL_SOURCE` e invia gli eventi a un broker HTTP locale. Tre processi indipendenti ricevono gli stessi dati e scrivono in `LOGISTICS_DWH`. Tutti i processi girano su un solo PC.

| Percorso | Quando scrive | Cosa conserva |
| --- | --- | --- |
| [RAW](docs/modello-raw.md) | All'arrivo di ogni evento | Evento, oggetti coinvolti e relativi legami |
| [Event-driven](docs/replay-distribuito.md) | Quando si apre o si chiude un'eccezione di consegna | Un movimento per ordine e collo |
| [Micro-batch](docs/replay-distribuito.md) | Quando la finestra oraria è completa | Tutti gli eventi del lotto e lo stato degli ordini modificati |

Il [consuntivo batch](docs/consuntivo.md) si avvia separatamente. Legge lo storico di `OCEL_SOURCE` e ricostruisce una riga per ordine, anche a replay fermo.

## Avvio rapido su Windows

La configurazione provata usa Python 3.14, SQL Server 2025 Standard Developer su `localhost`, autenticazione Windows e Microsoft ODBC Driver 18 for SQL Server. Per le query usa SQL Server Management Studio (SSMS).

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

Il replay riproduce due ore del 20 febbraio 2024, dalle 15:00 alle 17:00 UTC, in circa un minuto oltre al precaricamento e ai controlli. Senza `--raw` restano attivi event-driven e micro-batch.

In SSMS apri `LOGISTICS_DWH` e segui la [prova sull'ordine o-991728](docs/replay-distribuito.md#osservare-la-prova-in-ssms). Il `run_id` stampato a terminale identifica la stessa prova negli schemi `raw` e `replay`. A fine esecuzione il controllo deve riconciliare **20 eventi, 1.807 stati finali e 8 movimenti di eccezione**.

### Calcolare il consuntivo

```powershell
.\.venv\Scripts\python.exe .\consuntivo_ocel.py
```

Il risultato completo comprende 2.000 ordini nello schema `batch`. Per confrontarlo con la prima finestra usa il [consuntivo alle 16:00 UTC](docs/consuntivo.md).

## Struttura del progetto

I tre comandi si trovano nella radice. La cartella [ocel](ocel/) contiene il broker, il motore degli ordini e la gestione del RAW. In [sql](sql/) si trovano gli script per SQL Server e la [verifica indipendente](sql/sqlite/verifica_replay.sql), che usa SQLite in memoria senza creare file.
