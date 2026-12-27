# Caricamento ordini con Apache Hop e SQL Server

Aprire `carica_ordini.hwf` nel progetto `tesi-ocel`, ambiente `DEV`, configurazione
`local`. Impostare `RUN_ID` sul replay da elaborare (valore predefinito 23).
Il workflow non esegue Python e non avvia il simulatore.

## Collegamento locale

La connessione Logistica usa `localhost`, `DB_PORT=1433` e `DB_NAME=LOGISTICS_DWH`.
Il driver usa l’autenticazione integrata Windows. In questa configurazione
`serverSpn` è impostato direttamente nelle opzioni JDBC. Il parametro
`SPN_HOST` del workflow non modifica questo valore.
La validazione del certificato è disattivata per lo sviluppo su loopback.
Il driver Microsoft incluso in Hop 2.20 è mssql-jdbc-13.4.0.jre11.jar.
Per l'autenticazione integrata su Windows x64, verificare la disponibilità di
`mssql-jdbc_auth-13.4.0.x64.dll` nella directory `lib/core` di Hop, impostata
come java.library.path dagli script di avvio. Usare il pacchetto ufficiale
[Microsoft JDBC 13.4.0](https://learn.microsoft.com/en-us/sql/connect/jdbc/release-notes-for-the-jdbc-driver).
Riavviare Hop dopo l'eventuale aggiunta. Non versionare la DLL.

## Sequenza

1. Validare il parametro numerico e verificare il replay RAW completato.
2. Preparare schema batch, calendario 2023–2024, fact e registro delle verifiche.
3. Per ogni finestra, ricostruire lo stato dagli ultimi aggiornamenti micro-batch
   arricchiti con gli eventi RAW precedenti al taglio esclusivo. Riutilizzare i
   consuntivi associati o calcolare quelli mancanti da OCEL_SOURCE.
4. Confrontare i campi condivisi. Pubblicare lo stato finale solo se la fact del
   replay è assente. Se presente, confrontarla senza sovrascriverla. Le scritture
   di questa azione avvengono in una sola transazione. Lo schema e il controllo
   conclusivo sono azioni distinte.
5. Verificare che ogni finestra abbia un consuntivo. Per la prova 23 verificare
   anche i conteggi finali già misurati. I due consuntivi attesi sono 3 e 4.
   Ripetere lo stesso run per controllare che le cardinalità siano stabili.

Il replay 23 contiene già 1.807 righe. Per collaudare un primo inserimento usare
un altro replay RAW completato con metadati e senza fact. Non cancellare i dati
del replay 23. Il flusso richiede il fattore 60 e chiusure storiche a secondi interi.

## Controllo in SSMS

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
