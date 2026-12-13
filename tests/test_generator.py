import unittest, sys
from pathlib import Path
from decimal import Decimal
from datetime import datetime
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'src'/'producer'))
from generate_events import generate
class GeneratorTests(unittest.TestCase):
    def test_trip_invariants(self):
        rows=list(generate(100)); self.assertEqual(len({r['trip_id'] for r in rows}),100)
        for r in rows:
            self.assertLess(datetime.fromisoformat(r['pickup_datetime']),datetime.fromisoformat(r['dropoff_datetime']))
            self.assertEqual(sum(Decimal(str(r[k])) for k in ('fare_amount','tip_amount','tolls_amount')),Decimal(str(r['total_amount'])))
            self.assertGreater(r['trip_distance'],0)
