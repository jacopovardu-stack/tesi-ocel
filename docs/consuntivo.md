# Consuntivo ordini

Il consuntivo serve a leggere lo stato di ogni ordine a una data scelta e a
calcolare KPI di consegna. Per esempio, permette di confrontare il tempo di
consegna completa degli ordini su un collo con quello degli ordini multi-collo.

Il job Python apre il dataset OCEL in sola lettura. SQLite ricostruisce i
legami tra ordini, articoli e colli dagli eventi osservati. La durata in
secondi parte dall'inserimento dell'ordine e si ferma alla consegna
dell'ultimo articolo. Se l'ordine è incompleto, la durata è `NULL`.
[Query del consuntivo](../sql/sqlite/consuntivo_ordini.sql)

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

## Risultati in DBeaver

Apri `output_demo_sqlite/replay_distribuito.sqlite`. Il job salva in una
transazione l'esecuzione e le righe per ordine. `calcolo_ms` indica il
tempo reale impiegato dalla query per leggere e calcolare tutte le righe.

| Tabella o vista | Cosa trovi |
| --- | --- |
| `esecuzioni_consuntivo` | L'identificativo, il taglio storico, il numero di ordini e il tempo di calcolo. |
| `consuntivo_ordini` | Una riga per ordine per ogni esecuzione. |
| `ultimo_consuntivo_ordini` | Le righe dell'ultima esecuzione confermata. |

```sql
SELECT id_consuntivo, fino_a_utc, ordini, calcolo_ms
FROM esecuzioni_consuntivo
ORDER BY id_consuntivo DESC;

SELECT ordine, articoli_consegnati, articoli_previsti, eccezioni_aperte, tempo_consegna_completa_s
FROM ultimo_consuntivo_ordini
WHERE ordine = 'o-991728';
```

Sul log completo il consuntivo verifica 2.000 ordini. Al taglio delle
16:00 UTC, i 1.807 stati coincidono con il micro-batch. Per
`o-991728` risultano 2 articoli consegnati su 2, zero eccezioni aperte e
circa 13 giorni e 18 ore dall'inserimento al completamento.
