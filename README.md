# Piattaforma dati per la logistica distributiva

**Quanto prima si può segnalare una consegna fallita rispetto all'aggiornamento periodico di un ordine?** Il prototipo riproduce un log logistico e misura quando i due aggiornamenti diventano visibili in SQL Server.

Progetto di tesi di Jacopo Ardu, LM-31 in Ingegneria Gestionale, Sistemi ICT distribuiti.

Il produttore Python riproduce gli eventi di un log OCEL. Due consumer aggiornano in parallelo
le eccezioni operative e gli stati periodici degli ordini. A replay concluso Apache Hop coordina
il confronto con un consuntivo SQL indipendente e la pubblicazione nel Data Warehouse.

[Come funziona](docs/architettura.md) · [Risultati e limiti](docs/esperimenti.md)

## Avvio rapido su Windows

Ambiente collaudato con Python 3.14, SQL Server 2025 Standard Developer, ODBC Driver 18,
Apache Hop 2.20 e Java 21. SQL Server ascolta in locale sulla porta 1433.
Usare l’autenticazione Windows. I dati sono pubblici e simulati.

### Prima configurazione

Apri PowerShell nella radice del progetto.

```powershell
py -3.14 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
New-Item -ItemType Directory -Force data
```

1. Scarica il dataset simulato [Order Management OCEL 2.0, versione v3](https://doi.org/10.5281/zenodo.18373906) di Benedikt Knopp e Wil M. P. van der Aalst. Salva il file SQLite in `data/order-management.sqlite`.
2. In SSMS esegui [crea_database.sql](sql/setup/crea_database.sql). Alla prima importazione lo schema `dbo` di `OCEL_SOURCE` deve essere vuoto.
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

Annota il `run_id` al termine. Per ripetere la demo con Hop basta ripartire dal caricamento con lo stesso ID.

### Configurare Hop al primo utilizzo

1. Dopo il primo replay esegui [registro_etl.sql](sql/setup/registro_etl.sql) in SSMS.
2. Registra la cartella `hop` come progetto `tesi-ocel`. In `DEV` imposta `DB_PORT=1433` e `DB_NAME=LOGISTICS_DWH`. Riapri il progetto, scegli `local` e prova la connessione `Logistica`.
3. Esegui [inizializza_dwh.hwf](hop/inizializza_dwh.hwf) senza parametri. Ripeti dopo modifiche agli script di preparazione. Servono permessi per creare la procedura `batch.CalcolaConsuntivo`. Le tabelle esistenti non vengono migrate automaticamente.

<details>
<summary>Connessione Windows e problemi di autenticazione</summary>

Python usa ODBC su `127.0.0.1` con `OCEL_PORTA` e `OCEL_SPN`. Hop usa JDBC su `localhost`. Su un altro PC adatta `serverSpn` nelle opzioni di Logistica (`MSSQLSvc/JACOPO:1433` sulla macchina di prova). La fiducia nel certificato è limitata allo sviluppo locale.

Il driver Microsoft incluso in Hop 2.20 è mssql-jdbc-13.4.0.jre11.jar.
Per l'autenticazione integrata su Windows x64, verificare la disponibilità di
`mssql-jdbc_auth-13.4.0.x64.dll` nella directory `lib/core` di Hop, impostata
come java.library.path dagli script di avvio. Usare il pacchetto ufficiale
[Microsoft JDBC 13.4.0](https://learn.microsoft.com/en-us/sql/connect/jdbc/release-notes-for-the-jdbc-driver).
Riavviare Hop dopo l'eventuale aggiunta. Non versionare la DLL.

</details>

### Caricare e verificare gli ordini

Apri [carica_ordini.hwf](hop/carica_ordini.hwf), premi Avvio e inserisci il numero nella colonna **Valore** di `RUN_ID`. Il caricamento richiede fattore 60 e chiusure storiche a secondi interi.

Per la demo imposta `@run` in [verifica_demo.sql](tests/verifica_demo.sql). Sono attesi 1.807 ordini, di cui 1.730 completi, 38 parziali e 39 aperti. Al riavvio Hop controlla le righe già pubblicate. La verifica finale avviene dopo il commit.

[registro_etl.hpl](hop/registro_etl.hpl) registra automaticamente ogni tentativo in `etl.esecuzioni` e le azioni in `etl.dettaglio_esecuzioni`. Se SQL Server non risponde consulta il log locale di Hop.

### Avvio coordinato facoltativo

Con ambiente virtuale attivo e Hop già configurato, `python orchestrazione/avvia.py --run-id 93` rilancia solo Hop sul replay indicato. Senza `--run-id` crea una nuova demo RAW e poi la carica. Se Hop fallisce riusa l’ID stampato. L’opzione sperimentale `--prefect` richiede Prefect 3 e pyodbc nello stesso ambiente. Non serve per l’avvio diretto.

Per i report esegui [kpi.sql](sql/dwh/kpi.sql) in SSMS dopo il setup. Filtra entrambe le viste per lo stesso `run_id`. `KpiOrdini` richiede il caricamento Hop, `KpiEpisodi` legge OPS anche per le prove RAW completate senza Hop.

## Altre operazioni

- Test locali con SQLite originale e senza Hop in PowerShell tramite `.\.venv\Scripts\python.exe -m unittest discover`.
- Per le opzioni del replay usa `.\.venv\Scripts\python.exe replay_distribuito.py --help`. Per una nuova campagna esegui `.\.venv\Scripts\python.exe campagna.py --nome demo02`. Controlla spazio e tempi prima di aggiungere `--avvia`. Aggiungi `--repliche 1` per iniziare con 12 prove. Usa un processo alla volta. Ripeti lo stesso comando a codice invariato per completare le prove mancanti. Hop resta separato.

### Confrontare le frequenze

Con il virtualenv attivo, questo comando prepara tre prove dello stesso periodo senza ritardi artificiali. Aggiungi `--avvia` per eseguirle. Usa un nome distinto per ogni periodo o piano.

```powershell
python campagna.py --nome novembre01 --inizio 2023-11-22T13:00:00Z --fine 2023-11-22T15:00:00Z --confronta-finestre --repliche 1
```

Il riepilogo confronta l’anticipo di OPS sul micro-batch per evento a 15, 30 e 60 minuti. Un valore positivo indica che OPS arriva prima. Per i dettagli imposta `@campagna` in [confronta_latenze.sql](sql/verifiche/confronta_latenze.sql). Senza `--confronta-finestre` restano gli scenari A–F, che richiedono abbastanza eventi per le raffiche.

<details>
<summary>Verifica e recupero di OPS dopo un’interruzione</summary>



In SSMS usare una sessione senza transazioni aperte o implicite.
[verifica_ops.sql](sql/verifiche/verifica_ops.sql) richiama le procedure operative e annulla
le scritture di prova. Eseguirlo a replay fermo.

Per collaudare [recupera_ops.sql](sql/ops/recupera_ops.sql) lasciare `@run_id = NULL`. Lo script copia tre eventi della demo in una prova temporanea, ricostruisce due episodi, ripete il recupero e verifica che non ci siano duplicati. Il rollback finale elimina le righe della prova. I contatori IDENTITY possono avanzare.

Se la prova termina in stato `errore` o `interrotta`, inserire il numero dell’esecuzione al posto di `NULL` in questo script e avviarlo da SSMS. Le due procedure aggiornano gli episodi usando solo gli eventi RAW già confermati. Se una fallisce, entrambe le modifiche vengono annullate.

Il recupero lascia invariati stato della prova, registro, lotti e misure. Per ottenere un esperimento completo avvia un nuovo replay.

</details>
