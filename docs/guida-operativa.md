# Eseguire e verificare un caricamento

Per creare i database e importare il log seguire il [README](../README.md).
Eseguire i comandi PowerShell dalla radice del repository.

## Replay Python

ODBC usa `127.0.0.1`, porta `OCEL_PORTA` (1433) e `OCEL_SPN`
(predefinito `MSSQLSvc/<nome PC>:<porta>`). La fiducia nel certificato locale
è una scelta limitata al banco di prova. Per confrontare la copia SQL con SQLite senza inizializzare un database vuoto usare
`.\.venv\Scripts\python.exe importa_ocel.py --solo-verifica`.

| Parametro | Significato | Predefinito |
| --- | --- | --- |
| `--inizio` | Primo istante incluso, preceduto dal precaricamento | 20 febbraio 2024, 15 UTC |
| `--fine` | Primo istante escluso | 20 febbraio 2024, 17 UTC |
| `--finestra-minuti` | Minuti storici per lotto, intero positivo | 60 |
| `--velocita` | Accelerazione aggiuntiva rispetto a 60× | 2 |
| `--modalita-temporale` | `stress` mantiene i ritardi artificiali, `proporzionale` li divide per l’accelerazione complessiva | stress |
| `--servizio-ms MIN MAX` | Intervallo uniforme del servizio FIFO in ms prima della conversione | 0–0 nella prova semplice, 350–850 nelle prove con coda |
| `--trasporto` | Profilo sintetico prima della FIFO, ordinario, degradato o critico | baseline (nessun ritardo) |
| `--distribuzione` | Legge del trasporto casuale, lognormale o uniforme | lognormale |
| `--seme` | Seme del generatore dei tempi | 42 |
| `--replica` | Numero progressivo della ripetizione | 1 |

```powershell
$py = '.\.venv\Scripts\python.exe'
& $py replay_distribuito.py --raw --finestra-minuti 30 --replica 1
```

Scegliere una sola delle seguenti opzioni per volta e annotare i run prodotti.

| Opzione | Effetto |
| --- | --- |
| `--confronta-latenza` | Due prove, prima senza servizio simulato e poi con coda FIFO |
| `--confronta-raffica` | Due prove a parità di servizio, con gli ultimi N invii delle finestre selezionate prima distribuiti e poi raggruppati |
| `--fuori-ordine` | Ritarda il fallimento della demo oltre la chiusura, richiede il tratto con fallimento e consegna nella prima finestra |

Con `--trasporto ordinario`, `degradato` o `critico` le coppie mediana/P95 teoriche della
lognormale sono rispettivamente 100/500, 500/2.500 e 2.000/10.000 ms prima della conversione. L’uniforme
va da zero al doppio della mediana. Sono ipotesi sintetiche, salvate in `replay.profili_trasporto`.
Il seme controlla separatamente servizio e trasporto. Il profilo casuale esclude `--fuori-ordine`,
che rimane la prova deterministica. La percentuale conta gli eventi superati da almeno
un evento successivo sul totale degli eventi live, esclusi i marcatori.

Con `--confronta-raffica`, il default raggruppa gli ultimi dieci eventi della prima finestra.
Per ripetere una raffica di cinque eventi in ogni finestra usare `--eventi-raffica 5 --ogni-finestre 1`.
Con frequenza 2 sono selezionate le finestre 1, 3, 5 e così via. Se una finestra selezionata
non contiene abbastanza eventi, il confronto si ferma prima di creare le due esecuzioni. Per il DWH usare `--raw`.
Attendere la verifica di eventi, posizioni dei consumer, stati, movimenti, RAW e OPS.
Il `run_id` identifica il replay, `--replica` serve per raggruppare le ripetizioni.

## Campagna sulla demo

`python campagna.py` mostra il piano e stima lo spazio RAW senza scrivere dati.
`python campagna.py --avvia` esegue cinque repliche (semi 42–46) in entrambe le modalità.
Per una prima replica aggiungere `--repliche 1`. Ripetendo il comando senza questo limite
si completano le prove mancanti. Usare un solo processo alla volta e `--nome demo02`
per una campagna indipendente. I risultati restano in SQL Server, senza avviare Hop.

A è il riferimento senza ritardi artificiali. B e C usano trasporto degradato e critico.
D aggiunge a B il servizio FIFO 350–850 ms. E e F confrontano con D rispettivamente
una raffica da dieci eventi e due da cinque. In A la modalità temporale non cambia il carico.
La tabella `replay.configurazioni` identifica campagna, scenario e replica.

## Apache Hop

Registrare la cartella `hop` come progetto `tesi-ocel`. Selezionare l’ambiente `DEV`
con le variabili indicate sotto e la configurazione di esecuzione `local`.
La connessione Logistica usa `localhost`, `DB_PORT=1433` e `DB_NAME=LOGISTICS_DWH`.
Il driver usa l’autenticazione integrata Windows. In questa configurazione
`serverSpn` è impostato direttamente nelle opzioni JDBC. Su un altro PC verificare il nome host e la porta nello SPN.
La validazione del certificato è disattivata per lo sviluppo su loopback.
Il driver Microsoft incluso in Hop 2.20 è mssql-jdbc-13.4.0.jre11.jar.
Per l'autenticazione integrata su Windows x64, verificare la disponibilità di
`mssql-jdbc_auth-13.4.0.x64.dll` nella directory `lib/core` di Hop, impostata
come java.library.path dagli script di avvio. Usare il pacchetto ufficiale
[Microsoft JDBC 13.4.0](https://learn.microsoft.com/en-us/sql/connect/jdbc/release-notes-for-the-jdbc-driver).
Riavviare Hop dopo l'eventuale aggiunta. Non versionare la DLL.

Dopo il primo replay eseguire una volta in SSMS [registro_etl.sql](../sql/setup/registro_etl.sql).
Riaprire il progetto Hop per caricare i metadati. La pipeline [registro_etl.hpl](../hop/registro_etl.hpl)
registra automaticamente avvio e fine di `carica_ordini`. Per il setup consultare il log di Hop.

Eseguire [inizializza_dwh.hwf](../hop/inizializza_dwh.hwf) senza parametri dopo il primo replay e
quando cambiano gli script di preparazione. Crea gli oggetti mancanti, aggiorna la procedura
e verifica il calendario. Non migra automaticamente le tabelle esistenti.

Aprire [carica_ordini.hwf](../hop/carica_ordini.hwf), premere il triangolo di avvio e
inserire il numero del replay nella colonna **Valore** di `RUN_ID`. Il caricamento
richiede il fattore 60 e chiusure storiche a secondi interi. Il parametro è obbligatorio.
Nel solo workflow di inizializzazione, **Procedura SQL** crea o aggiorna `batch.CalcolaConsuntivo`, usata anche
dal comando autonomo. L’account deve poter definire la procedura nello schema `batch`.

In `etl.esecuzioni` ogni avvio ha un proprio `id_esecuzione`, collegato alle azioni in
`etl.dettaglio_esecuzioni`. Il tipo indica se la fact conteneva già il replay all’avvio.
Per confrontare i tempi evitare avvii simultanei sullo stesso replay. La durata del workflow
include il registro iniziale ed esclude quello finale. Se il database non risponde,
controllare anche il log locale di Hop perché il registro SQL può essere incompleto.

## Verifica e ripresa

```sql
USE LOGISTICS_DWH;
DECLARE @run bigint = 24; -- Impostare lo stesso RUN_ID scelto in Hop.
SELECT stato, COUNT(*) AS ordini
FROM dwh.FactOrdini WHERE run_id=@run GROUP BY stato;
SELECT v.id_consuntivo, b.fino_a_utc, b.ordini
FROM dwh.verifiche_ordini v
JOIN batch.esecuzioni_consuntivo b ON b.id_consuntivo=v.id_consuntivo
WHERE v.run_id=@run ORDER BY v.chiusura_ns;
```

Per la demo è disponibile anche il [controllo di regressione](../tests/verifica_demo.sql).
Impostare lo stesso identificativo nel file prima di eseguirlo in SSMS.
Ripetere il workflow con lo stesso ID. Devono restare invariati gli stati e gli
identificativi dei consuntivi. Per misurare un primo caricamento scegliere una prova
completata e ancora priva di righe nella fact.

Se fallisce la riconciliazione, SQL Server annulla le scritture dell’azione.
Le verifiche successive al commit possono invece segnalare anomalie su dati già pubblicati.
Consultare il log della prima azione fallita prima di riprovare con lo stesso ID.

## Consuntivo indipendente

```powershell
.\.venv\Scripts\python.exe consuntivo_ocel.py --fino-a 2024-02-20T16:00:00Z
```

Omettere `--fino-a` per l’intero log. Il comando crea un nuovo consuntivo.
La vista `batch.ultimo_consuntivo_ordini` segue l’ultimo ID generato.
Per un confronto storico selezionare l’ID associato alla finestra.

## Recupero operativo

In SSMS usare una sessione senza transazioni aperte o implicite.
[verifica_ops.sql](../sql/verifiche/verifica_ops.sql) richiama le procedure operative e annulla
le scritture di prova. Eseguirlo a replay fermo.

Per collaudare [recupera_ops.sql](../sql/ops/recupera_ops.sql) lasciare `@run_id = NULL`. Lo script copia tre eventi della demo in una prova temporanea, ricostruisce due episodi, ripete il recupero e verifica che non ci siano duplicati. Il rollback finale elimina le righe della prova. I contatori IDENTITY possono avanzare.

Se la prova termina in stato `errore` o `interrotta`, inserire il numero dell’esecuzione al posto di `NULL` in questo script e avviarlo da SSMS. Le due procedure aggiornano gli episodi usando solo gli eventi RAW già confermati. Se una fallisce, entrambe le modifiche vengono annullate.

Il recupero lascia invariati stato della prova, registro, lotti e misure. Per ottenere un esperimento completo avvia un nuovo replay.
