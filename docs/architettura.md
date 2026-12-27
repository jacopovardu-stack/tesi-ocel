# Dal tentativo fallito al consuntivo

Alle 16 del 20 febbraio 2024, chi consulta lo stato dell'ordine `o-991728` trova due articoli consegnati su due. Un operatore che avesse consultato il registro delle eccezioni qualche minuto prima avrebbe avuto un motivo per intervenire. Il secondo collo aveva avuto un tentativo di consegna fallito.

Entrambe le letture sono corrette. Per capire quale informazione serva occorre sapere **chi la usa, quale decisione deve prendere e quanto può aspettare**.

| Chi consulta i dati | Domanda | Aggiornamento |
| --- | --- | --- |
| Operatore logistico | Su quali colli o articoli posso intervenire adesso? | A ogni evento che modifica un episodio |
| Responsabile del turno | Come sono cambiati gli ordini nell'ultima ora? | Alla chiusura della finestra |
| Analista | Quanti ordini risultavano completi alla data scelta? | Al calcolo del consuntivo |

Il prototipo permette di misurare quanto tempo si guadagna pubblicando subito un'eccezione e di verificare che lo stato ricostruito a fine finestra sia corretto. La convenienza dell'aggiornamento immediato dipende anche dal costo di mantenerlo e dalla possibilità concreta di intervenire.

## 1. Dieci minuti nella vita di un ordine

Gli orari sono quelli del log, in UTC. All'inizio della prova il primo articolo è già arrivato. Il secondo viaggia nel collo `p-660995`.

```mermaid
sequenceDiagram
    participant L as Log storico
    participant O as Operatore
    participant M as Micro-batch
    L->>M: 15:00 · stato iniziale
    Note over M: 1 articolo su 2
    L->>O: 15:48:17 · tentativo fallito
    Note over O: Eccezione aperta
    L->>O: 15:58:52 · collo consegnato
    Note over O: Eccezione risolta
    L->>M: 16:00 · chiusura del lotto
    Note over M: 2 articoli su 2
```

L'eccezione dura **10 minuti e 35 secondi nel log**. Il lotto conserva entrambi gli eventi. Una fotografia dell'ordine alle 16, presa da sola, non permette di capire che la consegna ha incontrato una difficoltà.

Quei dieci minuti descrivono il processo logistico. Per misurare l'anticipo effettivo dell'avviso si confrontano sul PC gli istanti di conferma delle due scritture relative allo stesso evento. Una coda nel broker o una scrittura lenta possono ridurre il vantaggio.

## 2. Perché un solo fallimento riguarda quattro ordini

Il dataset pubblico [Order Management OCEL 2.0](https://doi.org/10.5281/zenodo.18373906) descrive eventi collegati a più oggetti. Un ordine può essere suddiviso fra colli diversi e un collo può riunire articoli di ordini diversi. Lo schema mostra solo i legami utili per seguire la consegna della prova.

```mermaid
flowchart TD
    A["Ordine o-991728"] --> I["Articolo i-886712"]
    A --> J["Articolo i-886711"]
    I --> P["Collo p-660983 già consegnato"]
    J --> Q["Collo p-660995"]
    B["Altri tre ordini"] --> K["Altri cinque articoli"]
    K --> Q
    F["Tentativo fallito"] --> Q
    D["Consegna riuscita"] --> Q
```

Per il trasportatore il problema riguarda un collo. Per chi segue gli ordini occorre sapere quali clienti potrebbero subire un ritardo. Da qui derivano tre conteggi della stessa vicenda.

| Dove si guarda | Cosa rappresenta una riga | Righe per questa vicenda |
| --- | --- | ---: |
| `raw.eventi` | Un evento del log | 2 |
| `ops.eccezioni_consegna` | Un episodio sul collo, aggiornato alla consegna | 1 |
| `replay.registro_eccezioni` | Un movimento per ordine coinvolto | 4 aperture + 4 chiusure |

Sommare le righe del registro per contare i tentativi falliti porterebbe a sovrastimare il fenomeno. Per quell'indicatore serve il numero di tentativi sul collo.

## 3. Come arrivano i dati

Il file SQLite pubblico è l'unica fonte iniziale. L'importazione ne verifica la copia in SQL Server, nel database `OCEL_SOURCE`. Il produttore Python legge la copia e riproduce gli eventi rispettando le distanze temporali del log, ridotte per la dimostrazione.

```mermaid
flowchart TD
    S["OCEL_SOURCE"] --> P["Produttore Python"]
    P --> B["Broker HTTP locale"]
    B --> C["Consumer event-driven"]
    B --> M["Consumer micro-batch"]
    C --> R["RAW confermato"]
    R --> T["Aggiornamento operativo"]
    T --> O["OPS per collo e articolo"]
    T --> G["Registro per ordine"]
    M --> F["Lotti e stati degli ordini"]
    S --> Q["Consuntivo SQL su richiesta"]
    Q --> A["batch.consuntivo_ordini"]
    A --> H["Hop e SQL a replay concluso"]
    R --> H
    F --> H
    H --> D["dwh.FactOrdini"]
```

Le frecce indicano il percorso dei dati. Il produttore invia i messaggi al broker. I consumer richiedono al broker i messaggi disponibili, ciascuno dalla propria posizione. Il consumer event-driven avvia la gestione operativa appena può elaborare il messaggio in sequenza. Non deve aspettare un'esecuzione programmata.

**Un solo processo alimenta il RAW.** Il secondo consumer serve al confronto sperimentale e riceve gli stessi messaggi direttamente dal broker. Può chiudere una finestra indipendentemente dal tempo impiegato dalle procedure OPS. Hop richiede il consuntivo quando manca il riferimento per una finestra. Si può calcolarlo anche a replay fermo.

Produttore, broker e consumer sono processi distinti sullo stesso PC. Questo consente di introdurre ritardi controllati e osservare le code. Il banco di prova non misura la latenza fra macchine diverse né la disponibilità di un cluster.

## 4. Cosa succede dopo la ricezione

Il RAW conserva anche gli eventi ordinari. Per esempio, un sollecito di pagamento resta disponibile per l'analisi, ma il prototipo gestisce operativamente soltanto le eccezioni di consegna e le indisponibilità degli articoli.

```mermaid
flowchart TD
    A["Messaggio ricevuto"] --> B{"È il prossimo in sequenza?"}
    B -->|No| C["Attesa del messaggio mancante"]
    C --> B
    B -->|Sì| D["Commit 1 · evento RAW e legami"]
    D --> E{"Evento rilevante?"}
    E -->|Consegna| F["Esamina il collo"]
    E -->|Scorte| G["Esamina gli articoli"]
    E -->|Altro| H["Commit 2 · modifiche e posizione"]
    F --> H
    G --> H
```

La separazione dei commit conserva il dato di partenza anche se l'aggiornamento operativo fallisce. In quel caso il RAW può essere più avanti di OPS. Il secondo commit comprende anche gli eventuali movimenti per ordine e la posizione raggiunta dal consumer. In caso di deadlock nella seconda fase il programma ritenta quella fase una volta.

L'ordine di elaborazione conta. Se il broker rende disponibile la consegna prima del fallimento, il consumer trattiene la consegna finché riceve il messaggio mancante. Questa scelta semplifica la ricostruzione e può ritardare anche ordini estranei al problema. La prova fuori ordine misura l'attesa. Il broker conserva i messaggi in memoria e un arresto completo richiede una nuova esecuzione per ripetere l'esperimento.

## 5. Quando un evento diventa un episodio

Un episodio raccoglie i fatti che riguardano lo stesso problema. Le procedure identificano la riga tramite esecuzione, oggetto ed evento di apertura. Inseriscono la riga all'apertura e la aggiornano quando il problema evolve. Così un nuovo tentativo sullo stesso collo non moltiplica le pratiche aperte.

### Consegne

```mermaid
stateDiagram-v2
    [*] --> APERTA : Primo fallimento
    APERTA --> APERTA : Altro tentativo fallito
    APERTA --> RISOLTA : Collo consegnato
    RISOLTA --> [*]
```

Una consegna riuscita senza precedenti fallimenti resta nel RAW e contribuisce allo stato dell'ordine. Per conoscere i problemi ancora da trattare si consulta `ops.vw_EccezioniConsegnaAperte`, filtrando il `run_id` della prova.

### Disponibilità degli articoli

```mermaid
stateDiagram-v2
    [*] --> INDISPONIBILE : Articolo esaurito
    INDISPONIBILE --> RIORDINATO : Riordino
    RIORDINATO --> PRELEVATO : Prelievo
    INDISPONIBILE --> PRELEVATO : Prelievo senza riordino osservato
    PRELEVATO --> [*]
```

Il riordino documenta una risposta al problema. L'articolo può essere ancora indisponibile. Il prelievo dimostra che è stato possibile utilizzarlo e chiude l'episodio. Dal solo prelievo non si ricava l'ora esatta del rientro a magazzino. La vista `ops.vw_IndisponibilitaArticoliAperte` permette di seguire i casi ancora in attesa.

## 6. Quali informazioni sono disponibili al taglio

Il RAW conserva eventi e oggetti, il ruolo di ciascun oggetto nell’evento, le variazioni degli attributi e le relazioni tra oggetti.
Il produttore trasmette una variazione quando sono osservabili sia l’oggetto sia il nuovo valore.
Una variazione autonoma non aumenta il conteggio degli eventi logistici.

**Relazioni.** I 28.391 legami di `object_object` non hanno una data. Il prototipo usa il legame esplicito OCEL e lo rende visibile al primo evento che documenta i due oggetti nei ruoli attesi. Questa regola sperimentale stabilisce quando il sistema può osservare il legame. La data effettiva di creazione resta sconosciuta.

| Evento usato come evidenza | Legami verificati nel log completo | Coppie |
|---|---|---:|
| Inserimento ordine | places, comprises | 9.659 |
| Prelievo articolo | is a | 7.659 |
| Preparazione collo | contains, packed by | 8.787 |
| Spedizione collo | shipped by, forwarded by con ruolo esplicito | 2.256 |

Nel log completo 28.361 legami hanno un evento di riferimento. In 78 spedizioni lo stesso dipendente è sia `forwarder` sia `shipper`. Il ruolo nella chiave permette di distinguere i due legami. Le 30 assegnazioni commerciali per cui gli eventi non distinguono il referente primario dal secondario restano in `OCEL_SOURCE` e sono escluse dal replay.

## 7. Dal replay al modello dimensionale

Dopo la chiusura del replay, Hop coordina il lavoro di SQL Server. Per ogni finestra
il sistema recupera l’ultimo stato disponibile di ciascun ordine, incluso lo stato iniziale
per gli ordini rimasti invariati. Dal RAW ricava cliente, inserimento, conferma e pagamento
considerando solo gli eventi precedenti al taglio UTC.

Il batch rilegge direttamente `OCEL_SOURCE`. Ricostruisce le associazioni tra ordini,
articoli e colli, poi calcola le consegne per articolo e i tentativi per collo.
Un ordine è completo quando tutti gli articoli risultano consegnati. La data di completamento
è la più tarda fra le prime consegne dei singoli articoli.

La riconciliazione confronta gli identificativi e i campi condivisi con il batch.
Cliente, conferma e pagamento provengono dal RAW e restano fuori da questo confronto.
`dwh.verifiche_ordini` associa ogni finestra al suo consuntivo.
Solo l’ultimo taglio alimenta `dwh.FactOrdini`, con chiave `(run_id, ordine)`.
Le cinque date del ciclo dell’ordine fanno riferimento allo stesso calendario `dwh.DimData`.

Per le istruzioni di esecuzione e ripresa consultare la [guida operativa](guida-operativa.md).
