# Quanto prima arriva l'avviso di una consegna fallita?

Nella prova con invii distribuiti, l'operatore ha potuto vedere l'apertura dell'eccezione **5,808 secondi prima** della pubblicazione del lotto. Concentrando dieci eventi in una raffica, l'anticipo è sceso a **2,211 secondi**. Il numero di eventi e i tempi di servizio assegnati dal broker erano gli stessi.

Il caso riguarda il collo `p-660995` dell'ordine `o-991728`. Il 20 febbraio 2024 il tentativo di consegna fallisce alle 15:48:17 UTC e la consegna riesce alle 15:58:52. Alle 16 il lotto contiene entrambi gli eventi e lo stato dell'ordine risulta già completo.

## Come leggere le misure

Il replay riproduce 20 eventi dalle 15 alle 17 UTC, dopo aver precaricato 18.789 eventi. Produttore, broker HTTP, consumer e SQL Server operano sullo stesso PC. Con fattore 60× e velocità 2, un'ora storica dura 30 secondi a schermo. Tutte le latenze riportate sono **millisecondi reali** misurati sul PC.

| Misura | Intervallo osservato |
| --- | --- |
| Latenza OPS | Dall'invio dell'evento al commit operativo, inclusa la scrittura RAW |
| Latenza micro-batch | Dallo stesso invio al commit del lotto contenente l'evento |
| Anticipo | Latenza micro-batch meno latenza OPS. Un valore positivo indica che OPS ha pubblicato per primo |
| Ritardo del lotto | Dalla chiusura pianificata della finestra al commit del lotto |

## 1. Dimezzare la finestra

La [query di confronto](../sql/confronta_latenze.sql) abbina le pubblicazioni dello stesso evento nei due percorsi. Considera solo gli eventi operativi comuni alle due prove. Ogni evento conta una volta, anche quando il collo riguarda più ordini.

| Misura | Run 15 · 60 minuti | Run 16 · 30 minuti |
| --- | ---: | ---: |
| Eventi per lotto | 13 + 7 | 2 + 11 + 5 + 2 |
| OPS in anticipo | 8 su 8 | 8 su 8 |
| Latenza media OPS (ms) | 38,37 | 35,82 |
| 95° percentile OPS (ms) | 63,75 | 73,52 |
| Latenza media micro-batch (ms) | 12.649,23 | 7.011,75 |
| Anticipo medio (ms) | 12.610,86 | 6.975,94 |
| Anticipo mediano (ms) | 10.163,88 | 6.915,77 |

La latenza media del lotto sugli otto eventi scende del 44,6%. Per il collo della demo, tuttavia, entrambe le configurazioni pubblicano il fallimento nel lotto delle 16. Una chiusura aggiuntiva alle 15:30 avvantaggia soltanto gli eventi precedenti a quell'ora nella prima finestra.

## 2. Introdurre una coda e concentrare gli invii

I run 18 e 19 isolano l'introduzione di un servizio FIFO con durata uniforme fra 350 e 850 ms per evento. I run 20 e 21 mantengono lo stesso profilo e seme 42. Nel run 21 il produttore trattiene gli ultimi dieci eventi della prima ora e li invia insieme alla scadenza del decimo.

| Misura in ms, salvo i conteggi | 18 · Base | 19 · FIFO | 20 · FIFO distribuito | 21 · FIFO con raffica |
| --- | ---: | ---: | ---: | ---: |
| Eventi in attesa su 20 | 0 | 6 | 6 | 13 |
| Attesa massima | 0 | 636 | 651 | 5.324 |
| Coda all'apertura | 0 | 598 | 601 | 3.306 |
| Servizio all'apertura | 0 | 402 | 402 | 402 |
| Latenza OPS all'apertura | 57 | 1.082 | 1.073 | 3.763 |
| Anticipo all'apertura | 5.857 | 5.782 | 5.808 | 2.211 |
| Coda alla chiusura | 0 | 0 | 0 | 4.404 |
| Servizio alla chiusura | 0 | 729 | 729 | 729 |
| Latenza OPS alla chiusura | 12 | 747 | 772 | 5.147 |
| Anticipo alla chiusura | 610 | 826 | 817 | 828 |
| Ritardo lotto delle 16 | 56 | 1.006 | 1.022 | 5.917 |
| Ritardo lotto delle 17 | 26 | 14 | 30 | 5 |

Nel run 19 la coda e il servizio assorbono 1.000 dei 1.082 ms necessari per pubblicare l'apertura. Anche il primo lotto rallenta. Per questo l'anticipo dell'avviso si riduce di soli 75 ms rispetto al run 18.

Con la raffica, invece, l'anticipo all'apertura diminuisce del 61,9% rispetto al run 20. Quello alla chiusura rimane vicino a 820 ms. La posizione del singolo evento nella raffica conta. La latenza dall'invio esclude il tempo durante il quale il produttore trattiene gli eventi per formare la raffica.

## 3. Quando arriva prima la consegna

Il broker trattiene il fallimento fino a due secondi reali dopo il rilascio del marcatore delle 16. La sequenza osservata è diversa da quella storica.

```mermaid
sequenceDiagram
    participant B as Broker
    participant C as Consumer operativo
    participant M as Micro-batch
    B->>C: Consegna riuscita
    Note over C: Manca il fallimento precedente
    B->>C: Marcatore delle 16
    Note over M: Lotto ancora incompleto
    B->>C: Fallimento in ritardo
    C->>C: Apertura e poi chiusura
    B->>M: Sequenza completa
    M->>M: Pubblicazione del lotto
```

Il consumer ha atteso **2.619 ms** dalla ricezione della consegna prima di elaborarla. Il micro-batch ha pubblicato **2.058 ms** dopo la scadenza prevista. I due intervalli partono da istanti diversi e si sovrappongono. Sommarli sovrastimerebbe il ritardo. I consumer avanzano indipendentemente una volta disponibile il messaggio mancante.

La verifica SQL ha riconciliato 20 eventi, 1.807 stati finali e 8 movimenti di consegna. Questi ultimi corrispondono a quattro ordini coinvolti, ciascuno con apertura e chiusura. Sono distinti dagli otto eventi operativi usati nel confronto delle latenze.

Includendo il precaricamento, il controllo RAW ha verificato 18.809 eventi, 9.826 oggetti, 131.672 relazioni evento-oggetto, 16.897 attributi e 25.492 relazioni tra oggetti. OPS ha riconciliato 191 episodi di consegna e 1.433 indisponibilità. Il riordino conserva la sequenza corretta, ma può lasciare all'operatore pochissimo tempo fra apertura e chiusura.

## Limiti e riproducibilità

Il test settimanale ha esteso il controllo a 413 eventi riprodotti in 168 finestre, con 19.202 eventi RAW complessivi, 193 episodi di consegna e 1.457 indisponibilità. Questo controllo riguarda la correttezza su un periodo più lungo. Le misure di latenza sopra riportate si riferiscono alle due ore della demo.

I risultati derivano dai riepiloghi del terminale e dalla query SQL. Le prove sono singole e il campione di otto eventi rende il 95° percentile sensibile ai valori estremi. I tempi dipendono dall'accelerazione scelta, dal carico locale e dal profilo simulato. Non consentono di stimare un livello di servizio in produzione.

Per ripetere gli scenari segui le [istruzioni del replay](replay-distribuito.md). Nella query sostituisci gli identificativi 15 e 16 con quelli delle tue esecuzioni.

## Verifica del caricamento dimensionale

Il 27 dicembre 2026 il confronto tra SQLite e OCEL_SOURCE ha verificato 258.171 righe
in 23 tabelle. Le connessioni di controllo a OCEL_SOURCE e LOGISTICS_DWH usavano TCP
locale sulla porta 1433, cifratura attiva e autenticazione NTLM.

Il replay del 20 febbraio 2024 dalle 15 alle 17 UTC ha precaricato 18.789 eventi
e ne ha riprodotti 20, distribuiti in due lotti da 13 e 7. Dopo le verifiche di RAW,
OPS e micro-batch, la prima pubblicazione si è interrotta durante la lettura dei
risultati SQL. Dopo la correzione della gestione dei risultati ODBC, il comando
`collaudo_dwh.py --riprendi 23` ha riutilizzato il replay completato.

| Taglio esclusivo UTC | Consuntivo | Ordini confrontati | Differenze sui campi condivisi |
|---|---:|---:|---:|
| 16:00 | 3 | 1.807 | 0 |
| 17:00 | 4 | 1.807 | 0 |

Il primo taglio è stato verificato in una tabella temporanea. Al secondo taglio
`dwh.FactOrdini` contiene 1.730 ordini completi, 38 parziali e 39 aperti per il
run 23. Il calendario comprende 731 giorni. I conteggi derivano dall'output del
collaudo. La prova verifica la correttezza degli stati e il recupero del caricamento.
Per misurare l'anticipo degli avvisi servono le latenze delle singole pubblicazioni.

Il [workflow Apache Hop](../hop/README.md) ha caricato il replay 24 sullo stesso
intervallo. Il confronto dei 13 campi di `FactOrdini` escluso `run_id` ha restituito
zero differenze sui 1.807 ordini rispetto al replay 23. Alla riesecuzione sono
rimasti 1.807 ordini distinti e gli stessi consuntivi (5 e 6). I 349 ms misurati
da Hop si riferiscono alla sola riesecuzione. La durata del primo caricamento
non è disponibile.
