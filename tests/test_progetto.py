"""Controlli sui riferimenti locali e sui rami del workflow."""

import json
from pathlib import Path
import unittest
from xml.etree import ElementTree

from ocel import RADICE, SQL
from replay_distribuito import CONTROLLO_SQLITE
from ocel.raw import SCHEMA


class TestProgetto(unittest.TestCase):
    def test_percorsi(self):
        for file in (CONTROLLO_SQLITE, SCHEMA, SQL / "replay/crea_replay.sql", SQL / "ops/crea_ops.sql"):
            self.assertTrue(file.is_file(), file)

    def test_workflow(self):
        home = RADICE / "hop"
        root = ElementTree.parse(home / "carica_ordini.hwf")
        self.assertEqual([p.text for p in root.findall("parameters/parameter/name")], ["RUN_ID"])
        actions = {a.findtext("name"): a for a in root.findall("actions/action")}
        edges = {(h.findtext("from"), h.findtext("evaluation")): h.findtext("to")
                 for h in root.findall("hops/hop") if h.findtext("enabled") == "Y"}
        visited = set()
        current = "Avvio"
        while current != "Esito positivo":
            self.assertNotIn(current, visited)
            visited.add(current)
            action = actions[current]
            if current != "Avvio":
                self.assertEqual(edges[current, "N"], "Caricamento interrotto")
            if action.findtext("type") == "SQL":
                path = action.findtext("sqlfilename").replace("${PROJECT_HOME}", str(home))
                self.assertTrue(Path(path).resolve().is_file(), path)
                self.assertEqual(action.findtext("sendOneStatement"), "Y")
                conn = home / "metadata/rdbms" / (action.findtext("connection") + ".json")
                self.assertEqual(json.loads(conn.read_text(encoding="utf-8"))["name"], action.findtext("connection"))
            current = edges[current, "Y"]
        self.assertEqual(visited, set(actions) - {"Esito positivo", "Caricamento interrotto"})
        self.assertEqual(actions["Caricamento interrotto"].findtext("type"), "ABORT")
