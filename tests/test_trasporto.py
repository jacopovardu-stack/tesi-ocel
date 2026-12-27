import unittest
from itertools import islice
from unittest.mock import patch

from ocel.broker import Broker, MS, RitardoTrasporto, ritardi_ns


class TestTrasporto(unittest.TestCase):
    def test_scala_temporale(self):
        for divisore in (1, 120):
            with self.subTest(divisore=divisore), Broker(
                (600, 600), trasporto="ordinario", divisore=divisore
            ) as b:
                b.ritardi = iter([500 * MS])
                with patch("ocel.broker.perf_counter_ns", return_value=100):
                    b.aggiungi([dict(evento="A", invio_ns=90)])
                arrivo = 100 + round(500 * MS / divisore)
                fine = arrivo + round(600 * MS / divisore)
                b.rendi_disponibili(fine - 1)
                self.assertFalse(b.consegne)
                b.rendi_disponibili(fine)
                evento = b.consegne[0]
                self.assertEqual(evento["ingresso_broker_ns"], 100)
                self.assertEqual(evento["ritardo_trasporto_ns"], arrivo - 100)
                self.assertEqual(evento["servizio_broker_ns"], fine - arrivo)

    def test_arrivi_e_confine(self):
        # A parte prima, B lo supera. Il marcatore è disponibile prima di A.
        with Broker((2, 2), trasporto="ordinario") as b:
            b.ritardi = iter([20 * MS, MS])
            with patch("ocel.broker.perf_counter_ns", side_effect=[0, MS, 3 * MS]):
                b.aggiungi([dict(evento="A", invio_ns=0)])
                b.aggiungi([dict(evento="B", invio_ns=MS)])
                b.aggiungi([dict(chiusura_ns=1, invio_ns=3 * MS)])
            b.rendi_disponibili(21 * MS)
            self.assertEqual([m["posizione"] for m in b.consegne], [2, 3])
            self.assertFalse(b.lotto_pronto(0))
            b.rendi_disponibili(22 * MS)
            self.assertEqual([m["posizione"] for m in b.lotto_pronto(0)], [1, 2, 3])
            self.assertEqual(b.messaggi[0]["disponibile_broker_ns"], 22 * MS)

    def test_seme_e_servizio(self):
        def prova(profilo):
            with Broker((350, 850), seme=42, trasporto=profilo) as b:
                b.aggiungi([dict(evento="storico"), dict(chiusura_ns=0)])
                b.aggiungi([dict(evento=str(i), invio_ns=1) for i in range(10)])
                b.rendi_disponibili(10**18)
                return [(m["servizio_broker_ns"], m.get("ritardo_trasporto_ns", 0))
                        for m in b.messaggi[2:]]
        base = prova("baseline")
        simulato = prova("critico")
        self.assertEqual(simulato, prova("critico"))
        self.assertEqual([s for s, _ in base], [s for s, _ in simulato])
        self.assertTrue(all(t == 0 for _, t in base))
        self.assertEqual([t for _, t in simulato],
                         list(islice(ritardi_ns("critico", "lognormale", 42), 10)))

    def test_uniforme_e_caso_controllato(self):
        valori = list(islice(ritardi_ns("ordinario", "uniforme", 42), 100))
        self.assertTrue(all(0 <= t <= 200 * MS for t in valori))
        with self.assertRaises(ValueError):
            Broker(ritardo=RitardoTrasporto("A", 1, 20), trasporto="critico")
