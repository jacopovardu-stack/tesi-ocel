# Quanto anticipo offre un avviso operativo?

**Anticipo** = pubblicazione del lotto meno pubblicazione dell’avviso di fallimento. Un valore positivo indica che OPS arriva prima. **Tempo residuo** = tempo dall’avviso alla consegna pianificata nel replay, con minimo zero. Si può battere il lotto quando ormai è troppo tardi per intervenire.

## Come leggere i tempi

Due ore storiche occupano 60 secondi di replay (fattore 60 e velocità 2, quindi 120×). Tra fallimento e consegna sul collo `p-660995` trascorrono 635 secondi storici, circa 5,29 secondi sul PC. Si distinguono l’istante previsto, l’invio effettivo e la pubblicazione in SQL Server.

In **stress** i ritardi artificiali restano interi. In **proporzionale** si dividono per 120. Il lavoro effettivo del PC resta misurato in tempo reale. I profili lognormali degradato e critico hanno rispettivamente mediana/P95 di 500/2.500 e 2.000/10.000 ms prima della scala. Sono ipotesi di simulazione.

Da D a F il broker serve un evento alla volta in ordine di arrivo, con servizio tra 350 e 850 ms prima della scala. E raggruppa gli ultimi dieci eventi della prima ora, F gli ultimi cinque di ciascuna ora.

## Campagna demo01

Le 60 esecuzioni completate coprono sei scenari e due modalità, con cinque repliche
per combinazione (semi 42–46). Lo [script di analisi](../tests/analisi_campagna.sql)
confronta gli stati finali, riepiloga l’anticipo dell’apertura e calcola, per ciascun seme,
le differenze E−D e F−D. Un valore negativo indica una riduzione dell’anticipo.
I semi variano i ritardi simulati sullo stesso episodio logistico. In A i ritardi artificiali
sono assenti e le repliche misurano la variabilità dell’ambiente.

Le prove condividono una sola impronta del codice. Il confronto ha abbinato 1.200
occorrenze di eventi tra i due percorsi e ha restituito gli stessi 1.807 stati finali
in ogni prova. L’avviso di tentativo fallito ha preceduto il lotto in 46 prove su 60.
In 11 di queste la consegna era già prevista entro l’istante di pubblicazione.

| Scenario | Anticipo mediano proporzionale (ms) | Anticipo mediano stress (ms) | Avvisi prima della consegna pianificata (proporzionale / stress) |
| --- | ---: | ---: | ---: |
| A · Senza ritardi artificiali | 5.819,40 | 5.825,68 | 5/5 · 5/5 |
| B · Trasporto degradato | 5.816,21 | 5.894,58 | 5/5 · 5/5 |
| C · Trasporto critico | 5.796,20 | 3.623,62 | 5/5 · 0/5 |
| D · Degradato e FIFO | 5.808,80 | 6.046,45 | 5/5 · 5/5 |
| E · D con una raffica da 10 | −61,11 | −73,61 | 0/5 · 0/5 |
| F · D con due raffiche da 5 | −2,62 | 1.292,41 | 0/5 · 0/5 |

In tutti i 20 confronti appaiati con D, le raffiche hanno ridotto l’anticipo.
La riduzione mediana è stata di 5.836 ms (E) e 5.818 ms (F) in modalità proporzionale,
di 6.204 ms (E) e 4.806 ms (F) in stress. In entrambi gli scenari il produttore
ha trattenuto il fallimento fino a dopo la consegna pianificata. Questa scelta
azzera già alla fonte il tempo residuo e impedisce di isolare il costo della sola coda.
Un residuo positivo indica tempo disponibile nella simulazione, senza garantire
che sia sufficiente per un intervento reale.

## Limiti e prossime misure

Il tratto è stato scelto per osservare un’eccezione breve. Otto eventi operativi
rendono instabile il 95° percentile. Per stimare il beneficio tipico variare periodi
e semi con repliche abbinate, mantenendo costanti velocità e configurazione del sistema.
Registrare il numero di eventi confrontabili, la mediana e la dispersione per scenario.
Le osservazioni locali sul log simulato non stimano un livello di servizio in produzione.

Per consultare `demo01` basta lo script SQL. I sorgenti di riferimento sono nel commit `2301287`. L’impronta dipende anche dai commenti e dai fine riga. Per nuove misure cambiare nome della campagna e aggiornare il filtro nello script di analisi.

## Costo del registro Hop

Sul replay 25 già caricato, [sei coppie alternate](../tests/misura_logging.ps1) dopo il riscaldamento hanno dato un incremento mediano di 146 ms per workflow e 280,5 ms per processo. Il workflow include il log iniziale ed esclude quello finale. Le due prove più lente hanno atteso memoria SQL con e senza registro. Questi tempi riguardano la riesecuzione locale.

[Torna alla guida](../README.md)
