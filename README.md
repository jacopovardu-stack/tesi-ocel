# Piattaforma dati per la logistica distributiva

Prototipo per la tesi LM-31 in Ingegneria Gestionale di Jacopo Ardu. Il replay
mostra quando diventano visibili le eccezioni di consegna e gli aggiornamenti
degli ordini multi-collo. Il consuntivo ricostruisce gli stati degli ordini
a partire dallo storico e li rende disponibili per i report.

L'esperimento usa il dataset simulato Order Management OCEL 2.0, versione v3,
di Benedikt Knopp e Wil M. P. van der Aalst. La sorgente è letta in sola lettura.
[Dataset su Zenodo](https://doi.org/10.5281/zenodo.18373906)

## Avvio rapido su Windows

La configurazione provata su Windows usa SQL Server 2025 Standard Developer
su localhost, autenticazione Windows e Microsoft ODBC Driver 18 for SQL Server.

Dalla radice del repository prepara l'ambiente Python 3.14.

~~~powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
New-Item -ItemType Directory -Force data
~~~

Salva il file SQLite v3 in `data/order-management.sqlite`. In SSMS esegui
[crea_database.sql](sql/crea_database.sql) per creare `OCEL_SOURCE` e `LOGISTICS_DWH`.
Poi importa il dataset con il comando seguente.

~~~powershell
.\.venv\Scripts\python.exe .\importa_ocel.py
~~~

La prima importazione richiede lo schema dbo vuoto in OCEL_SOURCE.
Lo script conserva gli offset dei timestamp e confronta tutte le righe con
SQLite prima di confermare la transazione. Una nuova esecuzione verifica
la copia esistente. LOGISTICS_DWH ospita il RAW del replay.

Il dataset v3 contiene 23 tabelle e 258.171 righe complessive, con
21.008 eventi di 11 tipi e 2.000 ordini.

## Replay distribuito

~~~powershell
.\.venv\Scripts\python.exe .\replay_distribuito.py --raw
~~~

Il produttore legge da `OCEL_SOURCE` e invia gli eventi al broker HTTP.
I tre consumer lavorano in processi separati.

| Percorso | Quando pubblica | Destinazione |
| --- | --- | --- |
| RAW (`--raw`) | A ogni evento ricevuto | SQL Server, schema `raw` in `LOGISTICS_DWH` |
| Event-driven | All'apertura o chiusura di un'eccezione | SQL Server, `replay.registro_eccezioni` |
| Micro-batch | Alla chiusura di ogni finestra completa | SQL Server, `replay.eventi_micro_batch` e `replay.stato_micro_batch` |

Il riproduttore invia il tratto del 20 febbraio 2024 dalle 15:00 alle 17:00 UTC
ai consumer attraverso il broker. A 60×, con la velocità di
visualizzazione predefinita, ogni ora del log dura 30 secondi sul PC.

La prova segue l'ordine `o-991728`. Si parte da 1/2 articoli consegnati.
L'event-driven registra l'apertura e la chiusura dell'eccezione di consegna.
Il primo lotto pubblica 13 eventi e aggiorna l'ordine a 2/2. Il secondo
lotto pubblica altri 7 eventi.

Alle 17:00 UTC il replay verifica 1.807 stati finali e 8 movimenti
di eccezione relativi a quattro ordini sullo stesso collo. I lotti
contengono 20 eventi. Con `--raw`, includendo i 18.789 eventi precaricati,
il controllo confronta 18.809 eventi, 9.826 oggetti, 131.672 associazioni
evento-oggetto, 16.897 attributi e 25.492 relazioni tra oggetti.

Per ripetere la prova sul file originale aggiungi `--database data/order-management.sqlite`.
Ometti `--raw` per escludere solo il consumer RAW. Il replay richiede comunque SQL Server.
La [guida al replay](docs/replay-distribuito.md) descrive le prove di latenza,
raffica e riordino. La [guida al RAW](docs/modello-raw.md) riporta i controlli in SSMS.

## Consuntivo ordini

Il consuntivo calcola una riga per ordine. La riga riporta quanti articoli
sono stati consegnati, quanti colli ha l'ordine e quante eccezioni sono
aperte. Per gli ordini completati riporta anche il tempo dall'inserimento
alla consegna completa.

```powershell
.\.venv\Scripts\python.exe .\consuntivo_ocel.py
```

Il comando legge lo storico di `OCEL_SOURCE` e pubblica il risultato nello
schema `batch` di `LOGISTICS_DWH`. Aggiungi `--fino-a 2024-02-20T16:00:00Z` per
ricostruire lo stato prima delle 16:00 UTC e confrontarlo con il micro-batch.
Puoi avviare il consuntivo a replay fermo.
[Guida al consuntivo e query SSMS](docs/consuntivo.md)

## Dove leggere i risultati

In SSMS apri `LOGISTICS_DWH`. Gli schemi `raw` e `replay` condividono il
`run_id`. Il consuntivo usa un proprio `id_consuntivo` nello schema `batch`.
Le prove precedenti restano nel vecchio archivio SQLite locale. Il replay
non lo aggiorna e non richiede più il parametro `--archivio`, ora rimosso.

## Struttura del codice

I tre script in radice sono i comandi da avviare. In [ocel](ocel/) si trovano
il broker, il motore che aggiorna gli ordini, la ricostruzione dei legami tra
oggetti e la scrittura RAW. Gli script per SQL Server sono in [sql](sql/).
Il [ricalcolo indipendente](sql/sqlite/verifica_replay.sql) usa SQLite in memoria.
