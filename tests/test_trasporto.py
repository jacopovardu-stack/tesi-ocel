import unittest
from itertools import islice
from unittest.mock import MagicMock, patch

import campagna
import replay_distribuito as replay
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

    def test_piano_finestre(self):
        inizio = replay.data_utc("2023-11-22T13:00:00Z")
        fine = replay.data_utc("2023-11-22T15:00:00Z")
        prove = list(campagna.piano("novembre", 2, inizio, fine, finestre=True))
        self.assertEqual([a.finestra_minuti for a in prove], [15, 30, 60, 60, 30, 15])
        self.assertTrue(all((a.inizio, a.fine, a.trasporto) == (inizio, fine, "baseline") for a in prove))
        self.assertEqual(len(list(campagna.piano("demo", 5))), 60)

    def test_riordino_richiede_stesso_collo_e_lotto(self):
        def evento(nome, tipo, collo):
            return replay.Evento(nome, tipo, replay.INIZIO_DEMO, (), collo)
        prova = [(0, evento("a", replay.FALLIMENTO, "p1")),
                 (1, evento("b", replay.CONSEGNA, "p2")),
                 (11, evento("c", replay.CONSEGNA, "p1"))]
        with patch.object(replay, "FINESTRA_NS", 10, create=True), patch.object(replay, "DURATA_NS", 30, create=True):
            with self.assertRaises(ValueError):
                replay.coppia_riordino(prova)
            prova.insert(2, (2, evento("d", replay.CONSEGNA, "p1")))
            ritardo, consegna = replay.coppia_riordino(prova)
            self.assertEqual((ritardo.evento, consegna), ("a", "d"))

    def test_consumer_termina_sull_ultimo_marcatore(self):
        args = replay.parametri().parse_args(["--run-id", "1"])
        db = MagicMock()
        marcatori = [{"posizione": i, "chiusura_ns": i - 1} for i in range(1, 10)]
        # Dopo l'ottava finestra il broker non invierà altri messaggi.
        with patch.object(replay, "DURATA_NS", 8, create=True), patch.object(
            replay, "richiesta", side_effect=[marcatori, AssertionError("Lettura oltre la fine")]
        ):
            self.assertEqual(replay.consuma_eventi(args, db), [])
        self.assertEqual(db.execute.call_args.args[1], (9, 1, replay.EVENT_DRIVEN))
