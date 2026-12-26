# Piattaforma dati per la logistica distributiva

Prototipo per la tesi LM-31 in Ingegneria Gestionale di Jacopo Ardu. Il replay
mostra quando diventano visibili le eccezioni di consegna e gli aggiornamenti
degli ordini multi-collo. Il consuntivo ricostruisce gli stati degli ordini
a partire dallo storico e li rende disponibili per i report.

## Dataset

L'esperimento usa il dataset simulato Order Management OCEL 2.0, versione v3,
di Benedikt Knopp e Wil M. P. van der Aalst. La sorgente è letta in sola lettura.
[Dataset su Zenodo](https://doi.org/10.5281/zenodo.18373906)

## Avvio rapido su Windows

1. Apri PowerShell nella cartella del repository. Crea l'ambiente con Python 3.14
   e la cartella per il file OCEL.

   ```powershell
   python -m venv .venv
   New-Item -ItemType Directory -Force data
   ```

2. Salva il file SQLite della versione v3 in `data/order-management.sqlite`.
3. Al primo avvio, segui la procedura di [importazione in SQL Server](#importazione-della-sorgente-in-sql-server).
4. Avvia il replay distribuito.

   ```powershell
   .\.venv\Scripts\python.exe .\replay_distribuito.py
   ```

Il replay distribuito legge da OCEL_SOURCE con pyodbc. Il riproduttore, il broker HTTP
e i due consumer girano come processi separati sullo stesso PC. I moduli
usati dal replay sono `replay_distribuito.py`, `broker_ocel.py`,
`replay_ocel.py` e `riferimento_ocel.py`.

## Importazione della sorgente in SQL Server

Per preparare la sorgente SQL Server, completa i primi due passaggi dell'avvio rapido.
La configurazione provata su Windows usa SQL Server 2025 Standard Developer
su localhost, autenticazione Windows e Microsoft ODBC Driver 18 for SQL Server.

1. In SSMS esegui [crea_database.sql](sql/crea_database.sql). Verifica che
   OCEL_SOURCE e LOGISTICS_DWH risultino entrambi ONLINE.
2. Nella radice del repository esegui in PowerShell

   ~~~powershell
   .\.venv\Scripts\python.exe -m pip install -r requirements.txt
   .\.venv\Scripts\python.exe .\importa_ocel.py
   ~~~

La prima importazione richiede lo schema dbo vuoto in OCEL_SOURCE.
Lo script conserva gli offset dei timestamp e confronta tutte le righe con
SQLite prima di confermare la transazione. Una nuova esecuzione verifica
la copia esistente. LOGISTICS_DWH ospita il RAW del replay.

Il dataset v3 contiene 23 tabelle e 258.171 righe complessive, con
21.008 eventi di 11 tipi e 2.000 ordini. Per controllare i conteggi in SSMS
esegui la query seguente.

~~~sql
SELECT ocel_type, COUNT(*) AS numero_eventi
FROM OCEL_SOURCE.dbo.[event]
GROUP BY ocel_type
ORDER BY numero_eventi DESC;
~~~

## Replay con broker e processi separati

Per ripetere una prova sulla sorgente SQLite originale aggiungi
`--database data/order-management.sqlite` al comando di avvio.
La sorgente predefinita è SQL Server anche per le prove di latenza, raffica e
riordino. In questa fase l'archivio dei risultati e il consuntivo usano SQLite.

Per aggiungere il [consumer RAW continuo](docs/modello-raw.md) esegui

~~~powershell
.\.venv\Scripts\python.exe .\replay_distribuito.py --raw
~~~

Il riproduttore invia il tratto del 20 febbraio 2024 dalle 15:00 alle 17:00 UTC
a entrambi i percorsi attraverso il broker. A 60×, con la velocità di
visualizzazione predefinita, ogni ora del log dura 30 secondi sul PC.

| Percorso | Quando pubblica | Risultato in SQLite |
| --- | --- | --- |
| Event-driven | Quando elabora l'evento che apre o chiude un'eccezione | `registro_eccezioni` |
| Micro-batch | Alla chiusura di ogni finestra completa | `eventi_micro_batch` e `stato_micro_batch` |

La prova segue l'ordine `o-991728`. Si parte da 1/2 articoli consegnati.
L'event-driven registra l'apertura e la chiusura dell'eccezione di consegna.
Il primo lotto pubblica 13 eventi e aggiorna l'ordine a 2/2. Il secondo
lotto pubblica altri 7 eventi.

| Opzione di avvio | Cosa mostra |
| --- | --- |
| Comando base | Due finestre e aggiornamento dell'ordine in circa un minuto |
| `--confronta-latenza` | Confronto tra il profilo base e una coda FIFO a servizio simulato |
| `--confronta-raffica` | Confronto tra invii distribuiti e dieci eventi inviati insieme allo stesso broker FIFO |
| `--fuori-ordine` | Elaborazione e pubblicazione quando il tentativo fallito arriva in ritardo |

In DBeaver apri `output_demo_sqlite/replay_distribuito.sqlite`. Lo stesso
archivio accoglie il replay con un `run_id` per prova e il consuntivo con un
`id_consuntivo` per calcolo.
[Guida al replay distribuito e query DBeaver](docs/replay-distribuito.md)

## Consuntivo ordini

Il consuntivo calcola una riga per ordine. La riga riporta quanti articoli
sono stati consegnati, quanti colli ha l'ordine e quante eccezioni sono
aperte. Per gli ordini completati riporta anche il tempo dall'inserimento
alla consegna completa.

```powershell
.\.venv\Scripts\python.exe .\consuntivo_ocel.py
```

Il comando usa l'intero log. Aggiungi `--fino-a 2024-02-20T16:00:00Z` per
ricostruire lo stato prima delle 16:00 UTC e confrontarlo con il micro-batch.
Puoi avviare il consuntivo a replay fermo.
[Guida al consuntivo e query DBeaver](docs/consuntivo.md)

## Collaudi e risultati

Il codice dei collaudi e della demo grafica è in `collaudi/`.
Sul log completo di 21.008 eventi, il riferimento SQL verifica 2.000 stati
finali e 1.570 movimenti del registro delle eccezioni. Il tratto del replay
distribuito verifica 1.807 stati finali sui dati acquisiti fino alle 17:00 UTC.

- [Demo locali, replay sull'intero log e benchmark](docs/collaudi-locali.md)
- [Risultati JSON di riferimento](risultati-replay/)

I file generati durante le nuove prove si salvano in locale in
`output_demo_sqlite/`, mentre `risultati-replay/` contiene i riferimenti
usati nella documentazione.
