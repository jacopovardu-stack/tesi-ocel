# Replay con broker e processi separati

Segui la [configurazione iniziale](../README.md#avvio-rapido-su-windows).
Esegui il comando dal terminale di VS Code aperto nella cartella della repository.

```powershell
.\.venv\Scripts\python.exe .\replay_distribuito.py
```

Il terminale indica la sorgente, l'indirizzo del broker e i PID dei processi.
Con `--raw` si aggiunge il [consumer RAW](modello-raw.md) per SQL Server.
Il replay legge le tabelle di `localhost/OCEL_SOURCE` in sola lettura con
autenticazione Windows. Se la connessione fallisce, la prova si interrompe.
Per usare esplicitamente il file originale aggiungi `--database data/order-management.sqlite`.
Il produttore legge il dataset OCEL in sola lettura e precarica sul broker
gli eventi precedenti alle 15:00 UTC del 20 febbraio 2024. I due consumer
ricostruiscono ciascuno il proprio stato dal prefisso, poi inizia il replay
delle due finestre storiche 15:00–16:00 e 16:00–17:00 UTC.

| Processo | Comportamento |
| --- | --- |
| Produttore | Emette gli eventi nell'ordine del log e comunica la chiusura di ogni finestra dopo l'ultimo evento della finestra. |
| Broker | Tiene il registro in memoria e lo serve via HTTP su `127.0.0.1` con posizioni di lettura indipendenti. |
| Event-driven | Legge all'arrivo, ricostruisce i legami ordine-collo e registra le aperture e le chiusure delle eccezioni di consegna. |
| Micro-batch | Legge il lotto a chiusura, registra tutti gli eventi della finestra e pubblica uno stato per ordine aggiornato nella stessa transazione. |

Un'ora storica vale 60 secondi del replay e, con `--velocita 2` (predefinito),
30 secondi di attesa sul PC. Usa `--velocita 1` per vedere una finestra in un
minuto. L'ora storica, l'emissione in nanosecondi sul clock del replay e l'ora
effettiva della scrittura sono dati distinti. La prova gira su un solo host.

Per l'ordine `o-991728` il terminale mostra **1/2 articoli consegnati** al
precaricamento. Alle **15:48:17 UTC** l'event-driven apre un'eccezione per il
collo `p-660995`. Alle **15:58:52 UTC** la consegna chiude l'eccezione.
Alle **16:00 UTC** il primo micro-batch registra 13 eventi e pubblica
lo stato **2/2 articoli consegnati**. Il lotto delle **17:00 UTC** contiene
altri 7 eventi. Il controllo finale confronta gli eventi dei lotti con la
sorgente e verifica in SQL le eccezioni del tratto e gli stati a ogni chiusura.

## Risultati storici con SQLite

Queste misure precedono la migrazione. Per misurare le latenze con SQL Server
occorre ripetere gli esperimenti, perché il tempo di commit è parte della misura.

Il confronto riguarda `o-991728` su un singolo PC Windows, con fattore 60×
e velocità di visualizzazione 2. Le esecuzioni 6 e 7 sono la prova base e
il profilo FIFO con seme 42. L'esecuzione 8 introduce l'arrivo fuori ordine.

| Misura sul clock reale | Base · run 6 | Coda FIFO · run 7 | Fuori ordine · run 8 |
| --- | ---: | ---: | ---: |
| Invio → commit dell'apertura | 15 ms | 1.013 ms | 7.865 ms |
| Invio → commit della chiusura | 21 ms | 738 ms | 2.590 ms |
| Ritardo del primo lotto rispetto alla scadenza | 10 ms | 998 ms | 2.054 ms |

La prova fuori ordine ha lasciato la consegna in attesa di elaborazione per
2.585 ms dopo la ricezione. Al ritorno dell'evento mancante, il micro-batch
ha pubblicato lo stato dell'ordine a 2/2 articoli consegnati e zero eccezioni
aperte. In ciascuna prova sono stati riconciliati 20 eventi del tratto,
1.807 stati e 8 movimenti delle eccezioni.

## Consultazione in SSMS

Seleziona `LOGISTICS_DWH` ed esegui le query con **F5**. Il replay crea
[lo schema e le tabelle](../sql/crea_replay.sql) al primo avvio. Il nuovo
`run_id` supera il massimo presente nel registro delle esecuzioni e nel RAW.
L'opzione `--database` cambia solo la sorgente. I risultati vanno sempre
su SQL Server. Il controllo finale usa SQLite in memoria per il ricalcolo
indipendente, senza creare file.

Durante il replay riesegui le query per osservare le transazioni confermate.
La chiusura
`0` identifica lo stato iniziale ricostruito dal prefisso.

```sql
USE LOGISTICS_DWH;
DECLARE @run_id bigint = (SELECT MAX(run_id) FROM replay.esecuzioni_distribuite);

SELECT storico_utc, evento, collo, movimento, invio_utc, scrittura_utc
FROM replay.registro_eccezioni
WHERE run_id = @run_id
  AND ordine = 'o-991728'
ORDER BY posizione;

SELECT chiusura_ns / 1000000000 AS chiusura_replay_s, consegnati, previsti, eccezioni
FROM replay.stato_micro_batch
WHERE run_id = @run_id
  AND ordine = 'o-991728'
ORDER BY chiusura_ns;

SELECT chiusura_ns / 1000000000 AS chiusura_replay_s, eventi, ordini_aggiornati
FROM replay.finestre_micro_batch
WHERE run_id = @run_id
  AND chiusura_ns > 0
ORDER BY chiusura_ns;
```

## Esperimento sulla latenza del broker

Esegui le due prove sullo stesso tratto con un solo comando.

```powershell
.\.venv\Scripts\python.exe .\replay_distribuito.py --confronta-latenza
```

Il comando impiega circa due minuti alla velocità predefinita. La prima
esecuzione usa un tempo di servizio simulato pari a zero. Nella seconda il
broker simula una coda FIFO con un tempo di servizio estratto uniformemente
tra 350 e 850 ms reali per evento. Il seme predefinito è 42. A parità di seme
e sequenza di emissione si ottengono gli stessi tempi di servizio assegnati.
I tempi osservati dipendono anche dal sistema operativo e dalla frequenza con
cui il produttore invia gli eventi.

Il produttore riceve la conferma di accodamento e prosegue sul clock del
replay. Gli eventi diventano leggibili in ordine di ingresso. I marcatori di
fine finestra seguono gli eventi che chiudono e hanno tempo di servizio zero.
Quando uno di questi eventi è ancora in coda, il micro-batch aspetta che
l'intero lotto sia leggibile. Le 16:00 UTC identificano il taglio storico,
mentre la pubblicazione può avvenire dopo la scadenza pianificata.

I tempi di servizio sono scelti per rendere osservabile la coda in questa
prova su un solo host. Il risultato confronta due configurazioni dello stesso
prototipo alla stessa velocità. Il ricalcolo SQL verifica gli stati e gli
eventi pubblicati in entrambe.

Le esecuzioni si aggiungono allo schema `replay`. `profili_broker`
collega l'esecuzione con coda al riferimento e conserva seme e intervallo di
servizio. `misure_latenza` registra i campioni sul clock monotono del PC.
`latenze_replay` li espone in millisecondi.

| Misura | Intervallo osservato |
| --- | --- |
| Coda broker | Dall'ingresso all'inizio del servizio simulato. |
| Servizio broker | Tempo assegnato dal simulatore prima che l'evento sia leggibile. |
| Ricezione a pubblicazione | Dalla risposta HTTP decodificata dal consumer al ritorno del commit su SQL Server. |
| Invio a pubblicazione | Dall'invio al broker al ritorno del commit su SQL Server. |
| Ritardo del lotto | Dalla scadenza pianificata al ritorno del commit del micro-batch. Corrisponde a `pianificato_a_pubblicazione_ms` per le righe con `evento IS NULL`. |

Il tempo di pubblicazione event-driven si valorizza quando viene confermato
un movimento dell'eccezione. Il riepilogo nel terminale mostra il ritardo
dell'avviso e il suo anticipo sulla pubblicazione del lotto che contiene
lo stesso evento. Puoi rileggere il confronto per `o-991728` in SSMS.

```sql
;WITH ultima AS (
    SELECT TOP (1) p.run_id, p.riferimento_run_id
    FROM replay.profili_broker p
    JOIN replay.profili_broker b ON b.run_id = p.riferimento_run_id
    JOIN replay.esecuzioni_distribuite e ON e.run_id = p.run_id
    WHERE b.servizio_max_ms = 0 AND e.stato = 'completata'
    ORDER BY p.run_id DESC
), prove AS (
    SELECT riferimento_run_id AS run_id, 'Base' AS scenario FROM ultima
    UNION ALL
    SELECT run_id, 'Coda FIFO' FROM ultima
)
SELECT p.run_id, p.scenario, r.movimento,
       ROUND(a.coda_broker_ms, 1) AS coda_ms,
       ROUND(a.servizio_broker_ms, 1) AS servizio_ms,
       ROUND(a.invio_a_pubblicazione_ms, 1) AS avviso_ms,
       ROUND(l.invio_a_pubblicazione_ms - a.invio_a_pubblicazione_ms, 1) AS anticipo_sul_lotto_ms
FROM prove p
JOIN replay.registro_eccezioni r ON r.run_id = p.run_id
JOIN replay.latenze_replay a ON a.run_id = r.run_id AND a.posizione = r.posizione AND a.percorso = 'event-driven'
JOIN replay.latenze_replay l ON l.run_id = r.run_id AND l.posizione = r.posizione AND l.percorso = 'micro-batch'
WHERE r.ordine = 'o-991728'
ORDER BY p.run_id, r.posizione;
```

## Esperimento sugli arrivi fuori ordine

Avvia la prova da VS Code. Alla velocità predefinita dura circa un minuto.

```powershell
.\.venv\Scripts\python.exe .\replay_distribuito.py --fuori-ordine
```

Il produttore emette il tentativo fallito `fail_p-660995_273` del collo
`p-660995` alle 15:48:17 UTC del log e la consegna `deliver_p-660995`
alle 15:58:52 UTC. Il broker trattiene il primo messaggio fino a due
secondi reali dopo aver reso disponibile il marcatore delle 16:00 UTC.
Il consumer event-driven riceve quindi la consegna prima del tentativo
fallito, pur avendo il produttore emesso i due eventi in ordine storico.

L'event-driven conserva in memoria i messaggi ricevuti oltre il vuoto di
sequenza. Quando arriva l'evento mancante, elabora in ordine di sorgente
il tentativo fallito e poi la consegna. Per `o-991728` si vedono l'apertura
e la chiusura dell'eccezione in questa sequenza.

Il micro-batch può leggere il lotto quando è disponibile l'intero prefisso
fino al marcatore. Durante l'attesa, in SSMS si vede l'ultimo stato
pubblicato, pari a 1/2 articoli consegnati. Dopo l'arrivo del tentativo
fallito il lotto delle 16:00 pubblica 13 eventi e aggiorna l'ordine a
2/2 con zero eccezioni aperte. La prova verifica esattamente questo
riordino e riconcilia gli stati con SQL a ogni chiusura.

`posizione` indica la sequenza assegnata all'ingresso del broker, che
in questa prova coincide con l'ordine di emissione del produttore.
`posizione_arrivo` indica l'ordine in cui il broker rende leggibili
i messaggi. Entrambe le sequenze includono i marcatori. La vista
`latenze_replay` distingue il ritardo artificiale del trasporto
dall'attesa fra ricezione e inizio elaborazione event-driven.

```sql
;WITH ultima AS (
    SELECT TOP (1) p.run_id, p.evento_trattenuto, p.confine_ns
    FROM replay.profili_riordino p
    JOIN replay.esecuzioni_distribuite e ON e.run_id = p.run_id
    WHERE e.stato = 'completata'
    ORDER BY p.run_id DESC
)
SELECT l.posizione, l.posizione_arrivo,
       COALESCE(l.evento, 'Marcatore di fine finestra') AS messaggio,
       ROUND(l.ritardo_trasporto_ms, 1) AS ritardo_trasporto_ms,
       ROUND(l.attesa_elaborazione_ms, 1) AS attesa_elaborazione_ms
FROM ultima u
JOIN replay.latenze_replay l ON l.run_id = u.run_id
WHERE (l.percorso = 'event-driven' AND l.evento IN (u.evento_trattenuto, 'deliver_p-660995'))
   OR (l.percorso = 'micro-batch' AND l.evento IS NULL AND l.chiusura_ns = u.confine_ns)
ORDER BY l.posizione_arrivo;
```

## Esperimento con una raffica

Quanto aspetta un evento quando ne arrivano dieci insieme? Il comando
ripete lo stesso tratto due volte e usa in entrambe le prove la coda FIFO
con servizio simulato da 350 a 850 ms e lo stesso seme. Alla velocità
predefinita il confronto dura circa due minuti.

```powershell
.\.venv\Scripts\python.exe .\replay_distribuito.py --confronta-raffica
```

Nel primo replay il produttore invia ogni evento al suo orario previsto.
Nel secondo trattiene gli ultimi dieci eventi della prima finestra e li
manda in un'unica richiesta quando è ora di emettere il decimo. I dieci
messaggi entrano nello stesso istante nella coda e conservano i timestamp
storici e la sequenza del log. Il marcatore delle 16:00 segue gli eventi
e il micro-batch pubblica il lotto quando li ha tutti disponibili.

L'attesa presso il produttore compare in `ritardo_invio_ms`. Il tempo
misurato in `coda_broker_ms` parte dall'ingresso nel broker e termina
all'inizio del servizio simulato. Il comando verifica gli output con SQL
e controlla che il broker abbia assegnato a ogni evento lo stesso tempo di
servizio nelle due prove.

Con seme 42 e velocità 2, le esecuzioni 9 e 10 hanno prodotto i seguenti
risultati per il lotto delle 16:00 UTC.

| Misura | Invii distribuiti | Raffica da dieci |
| --- | ---: | ---: |
| Eventi in attesa nel broker | 3 su 13 | 9 su 13 |
| Attesa massima nella coda | 616 ms | 5.133 ms |
| Ritardo del lotto dopo la chiusura prevista | 1.004 ms | 5.902 ms |

Il primo lotto contiene gli stessi 13 eventi e pubblica `o-991728` a 2/2
articoli consegnati in entrambe le prove.

In SSMS, questa query confronta la prima finestra delle ultime due
esecuzioni abbinate. `attesa_massima_ms` indica il tempo più lungo
trascorso in coda da un evento del lotto. `ritardo_invio_max_ms` comprende
l'attesa presso il produttore. `ritardo_lotto_ms` misura lo scarto fra la
chiusura prevista e il commit del lotto.

```sql
;WITH ultima AS (
    SELECT TOP (1) f.run_id, p.riferimento_run_id, f.chiusura_ns
    FROM replay.profili_raffica f
    JOIN replay.profili_broker p ON p.run_id = f.run_id
    JOIN replay.esecuzioni_distribuite e ON e.run_id = f.run_id
    WHERE e.stato = 'completata'
    ORDER BY f.run_id DESC
), prove AS (
    SELECT riferimento_run_id AS run_id, chiusura_ns, 'FIFO a invii distribuiti' AS scenario FROM ultima
    UNION ALL
    SELECT run_id, chiusura_ns, 'FIFO con raffica' FROM ultima
)
SELECT p.run_id, p.scenario, COUNT(*) AS eventi_lotto,
       SUM(CASE WHEN a.coda_broker_ms > 0 THEN 1 ELSE 0 END) AS eventi_in_coda,
       ROUND(MAX(a.coda_broker_ms), 1) AS attesa_massima_ms,
       ROUND(MAX(a.ritardo_invio_ms), 1) AS ritardo_invio_max_ms,
       ROUND(l.pianificato_a_pubblicazione_ms, 1) AS ritardo_lotto_ms
FROM prove p
JOIN replay.latenze_replay a ON a.run_id = p.run_id AND a.chiusura_ns = p.chiusura_ns
                    AND a.percorso = 'event-driven' AND a.evento IS NOT NULL
JOIN replay.latenze_replay l ON l.run_id = p.run_id AND l.chiusura_ns = p.chiusura_ns
                    AND l.percorso = 'micro-batch' AND l.evento IS NULL
GROUP BY p.run_id, p.scenario, l.pianificato_a_pubblicazione_ms
ORDER BY p.run_id;
```
