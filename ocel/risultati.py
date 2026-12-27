"""Lettura dei risultati di batch T-SQL con istruzioni miste."""

from contextlib import closing

import pyodbc

from . import SQL


def esegui_script(db, nome, *parametri, colonne=None):
    """Legge il primo risultato tabellare e propaga anche gli errori successivi."""
    testo = (SQL / nome).read_text(encoding="utf-8")
    righe = None
    try:
        with closing(db.execute(testo, *parametri)) as cur:
            while True:
                # USE, DDL e conteggi DML possono precedere la SELECT.
                if colonne is not None and righe is None and (descrizione := cur.description) is not None:
                    if len(descrizione) != colonne:
                        raise ValueError(f"{nome}: attese {colonne} colonne, trovate {len(descrizione)}.")
                    righe = [tuple(r) for r in cur.fetchall()]
                # Anche dopo la SELECT un errore SQL deve annullare la transazione.
                if not cur.nextset():
                    break
    except pyodbc.Error as err:
        raise RuntimeError(f"{nome}: {err}") from err
    if colonne is not None and not righe:
        raise ValueError(f"{nome}: nessun risultato tabellare con righe.")
    return righe
