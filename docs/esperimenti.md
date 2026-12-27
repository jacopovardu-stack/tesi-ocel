# Quanto anticipo offre un avviso operativo?

Il confronto abbina lo stesso evento nei due percorsi. Ogni evento conta una sola volta,
anche quando riguarda più ordini. La [query di confronto](../sql/verifiche/confronta_latenze.sql)
considera le pubblicazioni comuni alle due prove. Sostituire gli ID di esempio con quelli
delle esecuzioni scelte e controllare a parte gli eventi privi di pubblicazione.

## Tempi e misure

- **Tempo storico.** È la data dell'evento nel dataset. Determina a quale finestra appartiene.
- **Tempo del replay.** Con fattore 60×, un'ora storica corrisponde a 60 secondi simulati. Il parametro predefinito `--velocita 2` dimezza l'attesa sul PC. Usa `--velocita 1` per osservare ogni finestra per un minuto.
- **Tempo reale.** Il programma misura gli intervalli con l'orologio monotono del PC. A 120×, un ritardo artificiale di 500 ms vale 500 ms in modalità `stress` e 4,17 ms in `proporzionale`. La conversione riguarda trasporto, servizio FIFO e ritardo forzato. Python, SQL e Hop conservano i tempi effettivi.

Nella vista `replay.latenze_replay`, `latenza_equivalente_storica_ms` moltiplica la latenza dalla scadenza pianificata alla pubblicazione per l’accelerazione. È una lettura sulla scala del log, non una previsione dei tempi in produzione.

Il campo `scrittura_utc` viene valorizzato prima del commit. Per misurare la pubblicazione usa la vista `replay.latenze_replay`. I campioni vengono salvati al termine dei processi e la vista li esprime in millisecondi.

L’anticipo è la differenza tra il commit del lotto e quello operativo, stimati
dal client appena dopo la conferma SQL. Un valore positivo favorisce l’avviso.
La latenza operativa parte dall’invio e comprende la scrittura RAW. Nelle raffiche
misurare anche il ritardo precedente all’invio. Il tempo del workflow Hop è separato
dal replay e `calcolo_ms` del consuntivo si ferma prima del commit.

## Risultati preliminari

Il tratto del 20 febbraio 2024 dalle 15 alle 17 UTC contiene 20 eventi dopo
18.789 eventi precaricati. La prima ora comprende 13 eventi e la seconda 7.
I confronti seguenti usano velocità 2 e latenze in millisecondi reali.

### Frequenza di aggiornamento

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

### Coda, raffica e riordino

Con servizio FIFO uniforme tra 350 e 850 ms e seme 42, la raffica di dieci eventi
ha ridotto l’anticipo dell’apertura da 5.808 a 2.211 ms. A parità di eventi,
l’attesa massima in coda è salita da 651 a 5.324 ms. Questi valori riguardano
una coppia di prove e un solo episodio.

Nel caso fuori ordine il fallimento è arrivato dopo la consegna e dopo il marcatore.
L’attesa della consegna prima dell’elaborazione è stata di 2.619 ms e il ritardo
della pubblicazione del lotto di 2.058 ms. Gli intervalli si sovrappongono.

### Visibilità dell'eccezione sul collo p-660995

La seconda griglia di `confronta_latenze.sql` misura le latenze di apertura e chiusura
dal momento pianificato al commit OPS, includendo il ritardo prima dell'invio.
La visibilità è il tempo tra i due commit OPS. Il tempo residuo per intervenire
termina invece alla consegna pianificata e vale zero se l'avviso arriva dopo.

| Run | Trasporto lognormale, seme 42 | Apertura ms | Chiusura ms | Visibilità ms | Anticipo apertura ms¹ |
| --- | --- | ---: | ---: | ---: | ---: |
| 26 | Degradato | 770,43 | 1.200,98 | 5.722,21 | 5.756 |
| 27 | Critico | 7.804,51 | 4.688,53 | 2.175,69 | 2.200 |
| 28 | Degradato con FIFO | 1.988,74 | 2.622,07 | 5.925,00 | 5.957 |
| 29 | Degradato con FIFO e raffica | 12.623,59 | 7.357,68 | 25,75 | −17 |

¹ Anticipo sul lotto arrotondato al millisecondo. Nei run 28 e 29 il servizio dura
350–850 ms. Raggruppando dieci invii, gli eventi fuori ordine passano da 3 a 7 su 20.
Nel run 29 entrambe le pubblicazioni OPS avvengono dopo la consegna pianificata.
I 635 secondi storici corrispondono a 5,292 secondi sul PC. Il risultato riguarda
un solo episodio accelerato e un solo seme.

Con lo stesso profilo degradato e servizio FIFO, il run 30 a invii distribuiti e il
run 31 con due raffiche da cinque eventi hanno riconciliato 20 eventi e 1.807 stati finali
ciascuno. L’attesa massima in coda è salita da 1.035 a 2.435 ms e gli eventi fuori
ordine da 3 a 8. L’anticipo dell’apertura sul lotto è sceso da 5.949 a 2.828 ms.
Nel run 31 il produttore ha trattenuto il fallimento fino all’ultimo invio della finestra,
successivo alla consegna pianificata. Il tempo utile residuo era quindi già esaurito.
Rispetto al run 29 cambia anche la composizione delle raffiche, perché cinque eventi
raggruppati appartengono alla seconda finestra.

## Correttezza e ripetibilità

Il confronto della sorgente ha verificato 258.171 righe in 23 tabelle. Nelle due ore
della demo il replay ha riconciliato 20 eventi e otto movimenti riferiti a quattro
ordini. Il controllo settimanale ha esteso la verifica a 413 eventi in 168 finestre.

Il caricamento Hop ha restituito gli stessi 1.807 ordini del collaudo iniziale
sui 13 campi confrontati a fine replay. Alla riesecuzione sono rimasti invariati
i conteggi e gli identificativi dei due consuntivi. La durata del primo caricamento
non è disponibile. I 349 ms della riesecuzione misurano il controllo di dati già presenti.

## Riesecuzione del caricamento ordini

Sul replay 25 già pubblicato, `tests/misura_logging.ps1` avvia una nuova JVM per prova.
Dopo una coppia di riscaldamento, sei coppie alternano l'ordine con e senza registro ETL.
Separando la preparazione del DWH, la mediana del workflow è scesa da 1.127 a 1.016,5 ms
senza registro e da 1.281 a 1.176,5 ms con registro. Il confronto riguarda due serie locali.

Nella successiva serie diagnostica la differenza mediana appaiata (attivo meno disattivo)
è stata di 146 ms per il workflow e 280,5 ms per l'intero processo HopRun. Extended Events
ha acquisito tutti i 14 batch, inclusi i due di riscaldamento. Le due riconciliazioni più lente
hanno atteso memoria di esecuzione (`RESOURCE_SEMAPHORE`) per 5.395 ms su 5.694 ms con registro
e 13.065 ms su 13.327 ms senza registro. Le misure includono entrambi i picchi.
La causa della contesa resta da determinare.

## Limiti e prossime misure

Il tratto è stato scelto per osservare un’eccezione breve. Otto eventi operativi
rendono instabile il 95° percentile. Per stimare il beneficio tipico variare periodi
e semi con repliche abbinate, mantenendo costanti velocità e configurazione del sistema.
Registrare il numero di eventi confrontabili, la mediana e la dispersione per scenario.
Le osservazioni locali sul log simulato non stimano un livello di servizio in produzione.
