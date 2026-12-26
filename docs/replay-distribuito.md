# Replay distribuito

La prova segue un ordine in due finestre orarie. L'obiettivo è misurare quanto tempo passa dall'invio di un evento alla conferma della scrittura in SQL Server. L'event-driven pubblica il movimento di eccezione appena può elaborarlo. Il micro-batch aspetta tutti gli eventi della finestra.

Dopo la [configurazione iniziale](../README.md#avvio-rapido-su-windows), esegui il comando dalla radice del progetto.

```powershell
.\.venv\Scripts\python.exe .\replay_distribuito.py --raw
```

Il produttore legge `OCEL_SOURCE` e precarica 18.789 eventi precedenti alle 15:00 UTC del 20 febbraio 2024. Questo permette di ricostruire gli ordini già in corso. Il broker HTTP conserva i messaggi in memoria su `127.0.0.1`. Con `--raw` il consumer event-driven gestisce sia la [registrazione continua](modello-raw.md) sia gli episodi OPS. Il micro-batch ha una posizione indipendente nel broker.

## Scegliere il periodo e i lotti

Per confrontare le stesse due ore con finestre da mezz'ora, esegui da PowerShell

```powershell
.\.venv\Scripts\python.exe .\replay_distribuito.py --raw --inizio 2024-02-20T15:00:00Z --fine 2024-02-20T17:00:00Z --finestra-minuti 30 --velocita 2
```

Il risultato atteso è di 2, 11, 5 e 2 eventi nei quattro lotti. La durata nominale resta di un minuto. Per isolare l'effetto della finestra mantieni invariati periodo, velocità e profilo del broker.

| Parametro | Significato | Predefinito |
| --- | --- | --- |
| `--inizio` | Primo istante incluso, preceduto dal precaricamento | 20 febbraio 2024, 15 UTC |
| `--fine` | Primo istante escluso | 20 febbraio 2024, 17 UTC |
| `--finestra-minuti` | Minuti storici per lotto, intero positivo | 60 |
| `--velocita` | Accelerazione aggiuntiva rispetto a 60× | 2 |
| `--servizio-ms MIN MAX` | Intervallo uniforme del servizio FIFO in millisecondi reali | 0–0 nella prova semplice, 350–850 nelle prove con coda |
| `--seme` | Seme del generatore dei tempi | 42 |

Usa date ISO 8601 con fuso esplicito e secondi interi. Le finestre partono dall'inizio scelto. Un evento sul confine passa al lotto successivo. L'ultimo lotto chiude alla fine richiesta anche quando è più corto. Sono ammessi lotti vuoti, purché il periodo contenga almeno un evento.

Per una settimana simulata con finestre orarie e 168 secondi nominali, oltre a precaricamento, eventuali attese e verifiche, usa

```powershell
.\.venv\Scripts\python.exe .\replay_distribuito.py --raw --inizio 2024-02-20T15:00:00Z --fine 2024-02-27T15:00:00Z --velocita 60
```

La prova fuori ordine richiede che il fallimento e la consegna di `p-660995` ricadano nella stessa finestra e non accetta `--servizio-ms`. La raffica richiede almeno dieci eventi nella prima finestra. Con `--confronta-latenza` il servizio personalizzato si applica alla seconda esecuzione, con `--confronta-raffica` a entrambe.

I conteggi e gli orari riportati nelle sezioni successive si riferiscono alla demo predefinita.

## Osservare la prova in SSMS

Apri `LOGISTICS_DWH` e segui l'ordine `o-991728`. Il collo `p-660995` contiene articoli di quattro ordini. Ogni apertura genera quindi quattro righe nel registro e la chiusura ne genera altre quattro.

| Ora del log in UTC | Cosa osservare |
| --- | --- |
| 15:00 | Il micro-batch registra lo stato iniziale. È stato consegnato un articolo su due. |
| 15:48:17 | Il primo tentativo fallito sul collo apre un'eccezione. |
| 15:58:52 | La consegna dello stesso collo chiude l'eccezione. |
| 16:00 | Il lotto registra 13 eventi e aggiorna 7 ordini. Per `o-991728` risultano 2 articoli consegnati su 2. |
| 17:00 | Il secondo lotto registra altri 7 eventi e aggiorna 2 ordini. |

Esegui il blocco con **F5** durante la prova. Le query selezionano l'ultima esecuzione avviata. Per seguirne una specifica assegna a `@run_id` il numero stampato dal terminale.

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

La chiusura a zero secondi rappresenta il precaricamento. In `stato_micro_batch` compaiono solo gli ordini modificati in ciascun lotto. Se un ordine manca nella seconda finestra, resta valido il suo ultimo stato pubblicato.

Con `--raw` esegui anche questo controllo in sola lettura. Per osservare l'apertura con calma puoi avviare la prova con `--raw --velocita 1`. Il collo passa da `APERTA` a `RISOLTA` sulla stessa riga. L'articolo esaurito compare già prima delle 16:00. Evita di eseguire `verifica_ops.sql` durante il collaudo perché richiama le procedure di ricostruzione.

```sql
USE LOGISTICS_DWH;
DECLARE @run_id bigint = (SELECT MAX(run_id) FROM replay.esecuzioni_distribuite);

SELECT run_id, package_id, stato, numero_tentativi, evento_apertura, evento_chiusura
FROM ops.eccezioni_consegna
WHERE run_id = @run_id AND package_id = 'p-660995';

SELECT run_id, item_id, stato, evento_apertura, evento_riordino, evento_chiusura
FROM ops.indisponibilita_articoli
WHERE run_id = @run_id AND item_id = 'i-886960';
```

Il replay crea le [tabelle di destinazione](../sql/crea_replay.sql) al primo avvio. Alla fine confronta i 20 eventi dei lotti con la sorgente. Un [ricalcolo SQL in memoria](../sql/sqlite/verifica_replay.sql) verifica gli stati a ogni chiusura e gli 8 movimenti. Al termine gli ordini osservati sono 1.807.

## Recuperare OPS dopo un errore

Per il collaudo esegui lo script intero lasciando `@run_id = NULL`. Lo script copia tre eventi della demo in una prova temporanea, ricostruisce due episodi, ripete il recupero e verifica che non ci siano duplicati. Il rollback finale elimina le righe della prova. I contatori IDENTITY possono avanzare.

Se la prova termina in stato `errore` o `interrotta`, apri [recupera_ops.sql](../sql/recupera_ops.sql) in SSMS, sostituisci `NULL` con il numero dell'esecuzione e premi **F5**. Le due procedure aggiornano gli episodi usando solo gli eventi RAW già confermati. Se una fallisce, entrambe le modifiche vengono annullate.

Il recupero lascia invariati stato della prova, registro, lotti e misure. Per ottenere un esperimento completo avvia un nuovo replay.

## Come leggere i tempi

- **Tempo storico.** È la data dell'evento nel dataset. Determina a quale finestra appartiene.
- **Tempo del replay.** Con fattore 60×, un'ora storica corrisponde a 60 secondi simulati. Il parametro predefinito `--velocita 2` dimezza l'attesa sul PC. Usa `--velocita 1` per osservare ogni finestra per un minuto.
- **Tempo reale.** Il programma misura gli intervalli con l'orologio monotono del PC. Una pausa di 500 ms nel broker dura 500 ms reali. Il fattore del replay non si applica ai tempi di elaborazione.

Il campo `scrittura_utc` viene valorizzato prima del commit. Per misurare la pubblicazione usa la vista `replay.latenze_replay`. I campioni vengono salvati al termine dei processi e la vista li esprime in millisecondi.

| Misura | Intervallo o durata |
| --- | --- |
| `ritardo_invio_ms` | Dalla scadenza pianificata all'invio effettivo |
| `coda_broker_ms` | Attesa nel broker prima del servizio simulato |
| `servizio_broker_ms` | Durata di servizio assegnata dal simulatore |
| `ricezione_a_pubblicazione_ms` | Dalla ricezione del messaggio alla conferma del commit |
| `invio_a_pubblicazione_ms` | Dall'invio del messaggio alla conferma del commit |
| `pianificato_a_pubblicazione_ms` | Per il marcatore di fine finestra, ritardo del lotto rispetto alla scadenza prevista |

Il consumer event-driven registra il tempo di pubblicazione quando cambia un episodio OPS o viene scritto un movimento di consegna. Con `--raw` la misura dalla ricezione include l'eventuale attesa per il riordino, il commit RAW e quello operativo. Le tre prove seguenti si eseguono separatamente. Le query selezionano l'ultima prova completata del tipo indicato.

## Quanto incide la coda del broker?

```powershell
.\.venv\Scripts\python.exe .\replay_distribuito.py --raw --confronta-latenza
```

La prima esecuzione usa un tempo di servizio simulato nullo. La seconda serve gli eventi in ordine di ingresso (FIFO), estraendo per ciascuno un tempo uniforme tra 350 e 850 ms. Il seme predefinito è 42. A parità di sequenza il seme rende ripetibili i tempi assegnati, mentre il carico del PC può cambiare i tempi osservati.

L'intervallo scelto rende osservabile la coda su un solo PC. Il produttore prosegue dopo la conferma di accodamento. Il marcatore di fine finestra ha servizio nullo ma deve attendere gli eventi precedenti. Un valore positivo di `anticipo_sul_lotto_ms` indica di quanti millisecondi l'avviso ha preceduto il commit del lotto contenente lo stesso evento.

```sql
USE LOGISTICS_DWH;
WITH ultima AS (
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

## Cosa succede se arriva prima la consegna?

```powershell
.\.venv\Scripts\python.exe .\replay_distribuito.py --raw --fuori-ordine
```

Il produttore mantiene l'ordine storico. Il broker trattiene `fail_p-660995_273` fino a due secondi reali dopo il rilascio del marcatore delle 16:00. Il consumer riceve prima `deliver_p-660995`, ma aspetta il messaggio mancante prima di elaborare la consegna. L'eccezione viene quindi aperta e chiusa nella sequenza corretta.

Anche il micro-batch attende il completamento della sequenza. Fino ad allora l'ultimo stato visibile resta 1/2. Confronta `posizione` (ingresso nel broker) con `posizione_arrivo` (ordine di disponibilità). Il ritardo imposto al tentativo fallito e l'attesa della consegna già ricevuta sono due misure distinte.

```sql
USE LOGISTICS_DWH;
WITH ultima AS (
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

## Cosa cambia se dieci eventi arrivano insieme?

```powershell
.\.venv\Scripts\python.exe .\replay_distribuito.py --raw --confronta-raffica
```

Entrambe le esecuzioni usano la stessa coda FIFO e lo stesso seme. Nella seconda il produttore trattiene gli ultimi dieci eventi della prima ora e li invia insieme alla scadenza del decimo. I timestamp storici e l'ordine restano invariati. Il programma verifica che i dieci eventi entrino insieme nel broker e che i tempi di servizio assegnati coincidano nelle due prove.

La query distingue il ritardo presso il produttore, l'attesa in coda e il ritardo del lotto. La prima finestra comprende sempre 13 eventi.

```sql
USE LOGISTICS_DWH;
WITH ultima AS (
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

## Misure storiche con SQLite

Le misure seguenti provengono dalle esecuzioni precedenti alla migrazione, su un solo PC Windows con fattore 60×, velocità 2 e seme 42. Il tempo di commit rientra nella misura. Per quantificare le latenze su SQL Server occorre ripetere le prove.

| Misura sul clock reale | Base · run 6 | Coda FIFO · run 7 | Fuori ordine · run 8 |
| --- | ---: | ---: | ---: |
| Invio → commit dell'apertura | 15 ms | 1.013 ms | 7.865 ms |
| Invio → commit della chiusura | 21 ms | 738 ms | 2.590 ms |
| Ritardo del primo lotto rispetto alla scadenza | 10 ms | 998 ms | 2.054 ms |

Nel run 8 la consegna è rimasta in attesa di elaborazione per 2.585 ms dopo la ricezione. I run 9 e 10 confrontano invece il primo lotto con invii distribuiti e con una raffica.

| Misura | Invii distribuiti | Raffica da dieci |
| --- | ---: | ---: |
| Eventi in attesa nel broker | 3 su 13 | 9 su 13 |
| Attesa massima nella coda | 616 ms | 5.133 ms |
| Ritardo del lotto dopo la chiusura prevista | 1.004 ms | 5.902 ms |
