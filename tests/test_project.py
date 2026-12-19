import unittest, random, json
from datetime import datetime, timezone
from pathlib import Path
from src.generator import generate, FIELDS

class TestGenerator(unittest.TestCase):
    def test_schema_and_domains(self):
        rng=random.Random(42)
        now=datetime.now(timezone.utc)
        for i in range(2000):
            row=dict(zip(FIELDS,generate(rng,now,True,tx_id=f"t{i}")))
            self.assertGreater(row["amount"],0)
            self.assertGreater(row["avg_amount"],0)
            self.assertIn(row["is_fraud"],(0,1))
            self.assertEqual(row["currency"],"MAD")
            self.assertEqual(len(row["account_token"]),24)
    def test_live_no_label(self):
        row=dict(zip(FIELDS,generate(random.Random(7),datetime.now(timezone.utc),False,"fraud")))
        self.assertIsNone(row["is_fraud"])
    def test_reproducible_history(self):
        now=datetime(2025,1,1,tzinfo=timezone.utc)
        self.assertEqual(generate(random.Random(42),now,True,tx_id="x"),generate(random.Random(42),now,True,tx_id="x"))
    def test_overlap(self):
        now=datetime(2025,1,1,tzinfo=timezone.utc)
        rng=random.Random(42)
        labels=[generate(rng,now,True,tx_id=str(i))[-1] for i in range(10000)]
        self.assertGreater(sum(labels),200)
        self.assertLess(sum(labels),500)

class TestConfig(unittest.TestCase):
    def test_compose_services(self):
        import yaml
        config=yaml.safe_load(Path("docker-compose.yml").read_text())
        self.assertTrue({"postgres","kafka","connect","mlflow","worker","realtime","dashboard","airflow","grafana"} <= set(config["services"]))
        self.assertTrue(all(p.startswith("127.0.0.1:") for s in config["services"].values() for p in s.get("ports",[])))
    def test_grafana_queries(self):
        d=json.loads(Path("infra/grafana/dashboards/monitor.json").read_text())
        self.assertEqual(len(d["panels"]),6)
        for p in d["panels"]: self.assertEqual(p["datasource"]["uid"],"fraudpg")

if __name__=="__main__": unittest.main()
