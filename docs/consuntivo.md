# Consuntivo ordini

Il consuntivo serve a leggere lo stato di ogni ordine a una data scelta e a
calcolare KPI di consegna. Per esempio, permette di confrontare il tempo di
consegna completa degli ordini su un collo con quello degli ordini multi-collo.

Python avvia il calcolo su SQL Server. La query legge `OCEL_SOURCE`, la copia
del dataset originale, e ricostruisce i legami tra ordini, articoli e colli.
Il calcolo è indipendente dal replay e può includere eventi successivi
all'ultima finestra acquisita nel RAW. La durata in
secondi parte dall'inserimento dell'ordine e si ferma alla consegna
dell'ultimo articolo. Se l'ordine è incompleto, la durata è `NULL`.
[Query del consuntivo](../sql/consuntivo_ordini.sql)

## Esecuzione

Usa il terminale del repository con la
[configurazione iniziale](../README.md#avvio-rapido-su-windows). Il primo
comando legge l'intero log. Il secondo legge lo storico precedente alle
16:00 UTC del 20 febbraio 2024. Il taglio è esclusivo, perciò l'evento
delle 16:00 precise entra nel taglio successivo.

```powershell
.\.venv\Scripts\python.exe .\consuntivo_ocel.py
.\.venv\Scripts\python.exe .\consuntivo_ocel.py --fino-a 2024-02-20T16:00:00Z
```

## Risultati in SSMS

Al primo avvio Python esegue lo [script di creazione](../sql/crea_consuntivo.sql)
in `LOGISTICS_DWH`. A ogni avvio salva in una transazione l'esecuzione e le
righe per ordine. Sul log completo verifica che gli ordini siano 2.000 prima
di confermare la transazione. La misura `calcolo_ms` include il calcolo e
l'inserimento delle righe, esclude il commit e usa l'orologio del server.
Le vecchie misure SQLite riguardavano solo la lettura e il calcolo.

| Tabella o vista | Cosa trovi |
| --- | --- |
| `esecuzioni_consuntivo` | L'identificativo, il taglio storico, il numero di ordini e il tempo di calcolo. |
| `consuntivo_ordini` | Una riga per ordine per ogni esecuzione. |
| `ultimo_consuntivo_ordini` | Le righe dell'ultima esecuzione confermata. |

```sql
USE LOGISTICS_DWH;

SELECT id_consuntivo, avvio_utc, fino_a_utc, ordini, calcolo_ms
FROM batch.esecuzioni_consuntivo
ORDER BY id_consuntivo DESC;

SELECT ordine, articoli_consegnati, articoli_previsti, eccezioni_aperte, tempo_consegna_completa_s
FROM batch.ultimo_consuntivo_ordini
WHERE ordine = 'o-991728';
```

I valori di riferimento sono 2.000 ordini sul log completo e 1.807 al
taglio delle 16:00 UTC. Per
`o-991728` risultano 2 articoli consegnati su 2, zero eccezioni aperte e
circa 13 giorni e 18 ore dall'inserimento al completamento.
