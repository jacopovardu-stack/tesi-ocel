# Replay di eventi logistici con OCEL 2.0

## Obiettivo

Voglio misurare quanto tempo passa da un evento di consegna a quando diventa
visibile il nuovo stato di un ordine distribuito su più colli.

## Dataset

L'esperimento usa il file `order-management.sqlite` del dataset simulato
Order Management OCEL 2.0, versione v3, di Benedikt Knopp e Wil M. P. van der Aalst.
[Dataset su Zenodo](https://doi.org/10.5281/zenodo.18373906)

## Esperimento

Riprodurrò la stessa sequenza di eventi in modalità micro-batch ed event-driven.
Confronterò i tempi di aggiornamento e verificherò gli stati prodotti con un
calcolo storico indipendente sullo stesso file SQLite. Il primo caso di verifica
sarà l'ordine `o-990018`.