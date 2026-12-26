# Consuntivo ordini

Quanti ordini risultavano completi alle 16:00 UTC del 20 febbraio 2024? Il consuntivo ricostruisce lo stato di ciascun ordine usando gli eventi precedenti all'istante scelto. Senza una data di riferimento considera l'intero log.

Python avvia la [query SQL](../sql/consuntivo_ordini.sql) su `OCEL_SOURCE`. Il calcolo è indipendente dal replay e può includere eventi successivi all'ultima finestra acquisita nel RAW. Per confrontare i due percorsi occorre quindi usare lo stesso limite temporale.

## Esecuzione

Dopo la [configurazione iniziale](../README.md#avvio-rapido-su-windows), esegui da PowerShell il comando adatto alla prova.

**Log completo, 2.000 ordini**

```powershell
.\.venv\Scripts\python.exe .\consuntivo_ocel.py
```

**Prima delle 16:00 UTC, 1.807 ordini**

```powershell
.\.venv\Scripts\python.exe .\consuntivo_ocel.py --fino-a 2024-02-20T16:00:00Z
```

Il parametro `--fino-a` richiede un fuso orario. Un evento delle 16:00 precise rientra nella finestra successiva. I 1.807 ordini rappresentano tutti quelli osservati fino al taglio. Il primo micro-batch aggiorna solo i 7 ordini cambiati nell'ultima ora.

## Verifica in SSMS

Il programma crea le [tabelle e la vista](../sql/crea_consuntivo.sql) al primo avvio. Ogni esecuzione salva il riepilogo e il dettaglio in una sola transazione. Sul log completo verifica che gli ordini siano 2.000 prima del commit.

```sql
USE LOGISTICS_DWH;

SELECT id_consuntivo, avvio_utc, fino_a_utc, ordini, calcolo_ms
FROM batch.esecuzioni_consuntivo
ORDER BY id_consuntivo DESC;

SELECT id_consuntivo, fino_a_utc, ordine, articoli_consegnati, articoli_previsti,
       colli, tentativi_falliti, eccezioni_aperte, tempo_consegna_completa_s
FROM batch.ultimo_consuntivo_ordini
WHERE ordine = 'o-991728';
```

La vista mostra l'ultima esecuzione confermata. Per consultare una prova precedente filtra `batch.consuntivo_ordini` per `id_consuntivo`. Il valore `NULL` in `fino_a_utc` indica il log completo.

## Interpretazione

Per `o-991728` entrambi i comandi restituiscono due articoli consegnati su due colli, un tentativo fallito e zero eccezioni aperte. La consegna successiva ha risolto l'eccezione. Il tentativo fallito rimane nel conteggio storico.

Il tempo di consegna completa va dall'inserimento dell'ordine alla consegna dell'ultimo articolo. Per questo ordine è di 1.187.579 secondi, circa 13 giorni e 18 ore. Per un ordine incompleto il campo resta `NULL`. Nel confrontare gli ordini su uno o più colli conviene riportare anche quanti sono ancora incompleti al taglio scelto.

Il campo `calcolo_ms` misura il lavoro di SQL Server, inclusi il calcolo e l'inserimento delle righe, fino a prima del commit. Le misure del vecchio archivio SQLite comprendevano solo la lettura e il calcolo.
