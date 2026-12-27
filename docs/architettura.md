# Dal tentativo fallito al consuntivo

Il 20 febbraio 2024 il tentativo sul collo `p-660995` fallisce alle 15:48:17 UTC. La consegna riesce alle 15:58:52. Alle 16 l’ordine `o-991728` passa da uno a due articoli consegnati su due. Guardando solo lo stato di fine ora si perde il problema intervenuto nel frattempo.

Il collo riguarda quattro ordini. La stessa vicenda si conta in tre modi.

| Dove si guarda | Cosa rappresenta una riga | Righe per questa vicenda |
| --- | --- | ---: |
| `raw.eventi` | Un evento del log | 2 |
| `ops.eccezioni_consegna` | Un episodio sul collo, aggiornato alla consegna | 1 |
| `replay.registro_eccezioni` | Un movimento per ordine coinvolto | 4 aperture + 4 chiusure |

Sommare le righe del registro per contare i tentativi falliti porterebbe a sovrastimare il fenomeno. Per quell'indicatore serve il numero di tentativi sul collo.

## Requisiti e responsabilità

| Domanda | Dato da leggere | Controllo |
|---|---|---|
| Quanto presto emerge il problema? | Apertura OPS per collo | Anticipo sul lotto e tempo residuo alla consegna |
| Quali ordini sono coinvolti? | Registro dei movimenti per ordine | Un solo movimento per ordine ed evento |
| Quanto è avanzato un ordine? | Ultimo stato micro-batch disponibile | Confronto al medesimo taglio con il batch |
| Quanto dura il ciclo completo? | FactOrdini per replay e ordine | Separare gli ordini ancora aperti |

Sul log completo i 311 tentativi falliti incidono 1.117 volte sugli ordini. Per contare i tentativi fisici si sommano i tentativi degli episodi per collo. Ogni report seleziona un solo replay.

L’orchestrazione passa a Hop l’ID restituito dal replay verificato. Se il caricamento fallisce si riusa quell’ID. Il broker conserva i messaggi in memoria, quindi dopo un arresto del replay serve una nuova prova. La ricostruzione di OPS dal RAW recupera solo gli eventi confermati.

## Come arrivano i dati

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

## Quando si può pubblicare

Il consumer event-driven trattiene gli eventi fuori sequenza finché arriva la posizione mancante. Questo protegge l’ordine delle aperture e delle chiusure, ma può rallentare anche un collo indipendente. Dopo la conferma RAW aggiorna OPS. Un altro fallimento durante un episodio aperto non apre una seconda eccezione. Per gli articoli si segue il periodo di indisponibilità.

Il micro-batch attende tutti i messaggi fino al confine della finestra. Per la demo precarica 18.789 eventi e tratta prima 13 eventi, poi 7.

## Quali informazioni sono disponibili al taglio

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

## Dal replay al modello dimensionale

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

[Torna alla guida](../README.md)
