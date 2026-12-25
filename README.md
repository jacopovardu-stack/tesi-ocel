# Piattaforma dati per la logistica distributiva

Prototipo per la tesi LM-31 in Ingegneria Gestionale di Jacopo Ardu. Il replay
di un event log OCEL 2.0 permette di confrontare quando diventano visibili
le eccezioni di consegna e gli aggiornamenti degli ordini multi-collo.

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
3. Avvia il replay distribuito.

   ```powershell
   .\.venv\Scripts\python.exe .\replay_distribuito.py
   ```

Lo script usa la libreria standard di Python. Il riproduttore, il broker HTTP
e i due consumer girano come processi separati sullo stesso PC. I moduli
usati dal replay sono `replay_distribuito.py`, `broker_ocel.py`,
`replay_ocel.py` e `riferimento_ocel.py`.

## Replay con broker e processi separati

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
| `--fuori-ordine` | Elaborazione e pubblicazione quando il tentativo fallito arriva in ritardo |

In DBeaver apri `output_demo_sqlite/replay_distribuito.sqlite`. Ogni prova
si aggiunge allo stesso file con un nuovo `run_id`.
[Guida al replay distribuito, misure e query DBeaver](docs/replay-distribuito.md)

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

## Prossimo incremento

Il ricalcolo SQL che oggi verifica il replay diventerà un job periodico di
consuntivo, con una riga per ordine e il tempo dall'inserimento alla consegna
completa. Il job sarà avviato da Python con `sqlite3`. La query SQL sarà
versionata e le righe saranno pubblicate in una tabella consultabile in
DBeaver. Il collaudo confronterà i risultati sul log completo e lo stato
di `o-991728` al medesimo taglio storico delle 16:00 UTC. Prefect è il
candidato per la schedulazione dopo il collaudo del job.
