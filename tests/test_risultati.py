"""Simula la sequenza di risultati restituita dal driver SQL Server."""

import unittest
from unittest.mock import Mock, PropertyMock

import pyodbc

from ocel.risultati import esegui_script


class TestRisultati(unittest.TestCase):
    def test_consuntivo_dopo_scritture(self):
        db = Mock()
        cur = db.execute.return_value
        type(cur).description = PropertyMock(side_effect=[None, None, ("id_consuntivo", "ordini")])
        cur.nextset.side_effect = [True, True, True, False]
        cur.fetchall.return_value = [(1, 1807)]
        self.assertEqual(esegui_script(db, "batch/consuntivo_ordini.sql", None, colonne=2), cur.fetchall.return_value)
        cur.fetchall.assert_called_once()
        self.assertEqual(cur.nextset.call_count, 4)
        cur.close.assert_called_once()

    def test_risultato_assente(self):
        db = Mock()
        cur = db.execute.return_value
        cur.description = None
        cur.nextset.return_value = False
        with self.assertRaisesRegex(ValueError, "batch/consuntivo_ordini.sql"):
            esegui_script(db, "batch/consuntivo_ordini.sql", None, colonne=2)
        cur.fetchall.assert_not_called()

    def test_errore_dopo_select(self):
        db = Mock()
        cur = db.execute.return_value
        cur.description = ("id", "ordini")
        cur.fetchall.return_value = [(1, 1807)]
        cur.nextset.side_effect = pyodbc.Error("errore differito")
        with self.assertRaisesRegex(RuntimeError, "consuntivo_ordini.sql.*errore differito"):
            esegui_script(db, "batch/consuntivo_ordini.sql", "2024-02-20T17:00:00Z", colonne=2)
        cur.close.assert_called_once()

    def test_sola_scrittura(self):
        db = Mock()
        cur = db.execute.return_value
        cur.nextset.side_effect = [True, False]
        esegui_script(db, "batch/calcola_consuntivo.sql")
        cur.fetchall.assert_not_called()
        self.assertEqual(cur.nextset.call_count, 2)
