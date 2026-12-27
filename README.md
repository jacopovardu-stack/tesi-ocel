# Piattaforma dati per la logistica distributiva

**Quanto prima si può segnalare una consegna fallita rispetto all'aggiornamento periodico di un ordine?** Il prototipo riproduce un log logistico e misura quando i due aggiornamenti diventano visibili in SQL Server.

Progetto di tesi di Jacopo Ardu, LM-31 in Ingegneria Gestionale, Sistemi ICT distribuiti.

Il produttore Python riproduce gli eventi di un log OCEL. Due consumer aggiornano in parallelo
le eccezioni operative e gli stati periodici degli ordini. A replay concluso Apache Hop coordina
il confronto con un consuntivo SQL indipendente e la pubblicazione nel Data Warehouse.

| Per approfondire | Contenuto |
| --- | --- |
| [Architettura](docs/architettura.md) | Componenti, regole temporali e modello dati |
| [Guida operativa](docs/guida-operativa.md) | Connessioni, scenari, caricamento e recupero |
| [Esperimenti](docs/esperimenti.md) | Metodo, risultati preliminari e limiti |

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

Attendere il completamento e annotare il `run_id`. Al primo utilizzo eseguire [inizializza_dwh.hwf](hop/inizializza_dwh.hwf) senza parametri. Poi aprire [carica_ordini.hwf](hop/carica_ordini.hwf)
nel progetto Hop e impostare `RUN_ID` con quel numero. Per il primo avvio seguire la
[configurazione di Hop](docs/guida-operativa.md#apache-hop).

## Verifica locale

```powershell
.\.venv\Scripts\python.exe -m unittest discover -v
```

I test in memoria richiedono il file SQLite originale. Il collaudo JDBC su SQL Server
si esegue separatamente seguendo la guida operativa.
