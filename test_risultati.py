"""Simula la sequenza di risultati restituita dal driver SQL Server."""

import unittest
from unittest.mock import Mock, PropertyMock

import pyodbc

from ocel.risultati import esegui_script


class TestRisultati(unittest.TestCase):
    def test_calendario_dopo_ddl(self):
        db = Mock()
        cur = db.execute.return_value
        type(cur).description = PropertyMock(side_effect=[None, None, ("giorni", "dal", "al")])
        cur.nextset.side_effect = [True, True, True, False]
        cur.fetchall.return_value = [(731, "2023-01-01", "2024-12-31")]
        self.assertEqual(esegui_script(db, "crea_dwh.sql", colonne=3), cur.fetchall.return_value)
        cur.fetchall.assert_called_once()
        self.assertEqual(cur.nextset.call_count, 4)
        cur.close.assert_called_once()

    def test_risultato_assente(self):
        db = Mock()
        cur = db.execute.return_value
        cur.description = None
        cur.nextset.return_value = False
        with self.assertRaisesRegex(ValueError, "pubblica_fact.sql"):
            esegui_script(db, "pubblica_fact.sql", 23, 1, colonne=2)
        cur.fetchall.assert_not_called()

    def test_errore_dopo_select(self):
        db = Mock()
        cur = db.execute.return_value
        cur.description = ("id", "ordini")
        cur.fetchall.return_value = [(1, 1807)]
        cur.nextset.side_effect = pyodbc.Error("errore differito")
        with self.assertRaisesRegex(RuntimeError, "consuntivo_ordini.sql.*errore differito"):
            esegui_script(db, "consuntivo_ordini.sql", "2024-02-20T17:00:00Z", colonne=2)
        cur.close.assert_called_once()

    def test_sola_scrittura(self):
        db = Mock()
        cur = db.execute.return_value
        cur.nextset.side_effect = [True, False]
        esegui_script(db, "stato_fact.sql", 23)
        cur.fetchall.assert_not_called()
        self.assertEqual(cur.nextset.call_count, 2)
