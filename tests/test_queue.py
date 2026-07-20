import csv
import tempfile
import unittest
from pathlib import Path

from queue_forge import Job, export, generate, metrics, read_jobs, replay


class QueueTest(unittest.TestCase):
    def test_single_server(self):
        visits, peak = replay([Job(0, 4), Job(1, 3), Job(6, 2)], 1)
        self.assertEqual([v.wait for v in visits], [0, 3, 1])
        self.assertEqual(peak, 1)
        report = metrics(visits, peak, 1, 1)
        self.assertEqual(report["busy"], 100)
        self.assertAlmostEqual(report["avg_queue"], 4 / 9)
        self.assertEqual(report["p95"], 3)
        self.assertAlmostEqual(report["sla"], 200 / 3)

    def test_exact_time_tie(self):
        visits, peak = replay([Job(0, 1), Job(0, 1), Job(1, 1)], 1, 1)
        self.assertEqual([v.start for v in visits], [0, 1, 2])
        self.assertEqual(peak, 1)

    def test_no_waiting_room(self):
        visits, peak = replay([Job(1, 5), Job(2, 3), Job(6, 4)], 1, 0)
        self.assertEqual([v.wait for v in visits], [0, None, 0])
        self.assertEqual(peak, 0)
        m = metrics(visits, peak, 1, 0)
        self.assertEqual(m["lost"], 1)
        self.assertAlmostEqual(m["sla"], 200 / 3)
        self.assertEqual(m["busy"], 90)

    def test_two_servers(self):
        visits, peak = replay([Job(0, 5), Job(0, 3), Job(1, 10), Job(2, 1)], 2)
        self.assertEqual([v.server for v in visits], [1, 2, 2, 1])
        self.assertEqual([v.start for v in visits], [0, 0, 3, 5])
        self.assertEqual(peak, 2)

    def test_synthetic(self):
        jobs = generate(200, 30, 3, 42)
        self.assertEqual(jobs, generate(200, 30, 3, 42))
        one, _ = replay(jobs, 1)
        two, _ = replay(jobs, 2)
        self.assertTrue(all(b.wait <= a.wait for a, b in zip(one, two)))

    def test_invalid_input(self):
        for jobs in [[], [Job(1, 0)], [Job(1, 2), Job(0, 1)], [Job(float("nan"), 3)]]:
            with self.assertRaises(ValueError):
                replay(jobs, 1)
        with self.assertRaises(ValueError):
            generate(1, 0, 1, 1)

    def test_log(self):
        visits, _ = replay(read_jobs(Path("examples/morning.csv")), 1, 0)
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp, "visits.csv")
            export(path, visits)
            with path.open(encoding="utf-8", newline="") as stream:
                rows = list(csv.DictReader(stream))
            self.assertEqual(len(rows), 12)
            self.assertEqual(rows[1]["status"], "rejected")
            self.assertEqual(rows[1]["wait"], "")

    def test_two_scenarios_cli(self):
        import subprocess
        import sys

        run = subprocess.run(
            [sys.executable, "queue_forge.py", "--servers", "1,3", "--seats", "2",
             "--sla", "3", "replay", "examples/morning.csv"],
            check=True, capture_output=True, text=True,
        )
        scenarios = run.stdout.splitlines()[2:]
        self.assertEqual(len(scenarios), 2)
        self.assertEqual(scenarios[0].split()[0:2], ["1", "6"])
        self.assertEqual(scenarios[1].split()[0:2], ["3", "0"])
