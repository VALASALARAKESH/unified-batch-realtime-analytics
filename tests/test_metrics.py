import json, sqlite3, unittest
from src.metrics import *
E=[json.loads(l) for l in (ROOT/'examples/payment_events.jsonl').read_text().splitlines()]
EARLY='2026-01-15T10:30:00Z'; LATE='2026-01-15T11:30:00Z'
class Tests(unittest.TestCase):
    def test_dedup(self): self.assertEqual(len(canonical(E,EARLY)),5)
    def test_late_revision(self): self.assertEqual({e['attempt_id']:e['status'] for e in canonical(E,LATE)}['a3'],'SUCCESS')
    def test_order_independent(self): self.assertEqual(calculate(E,'2.1.0',LATE,'batch'),calculate(E[::-1],'2.1.0',LATE,'batch'))
    def test_v2_early(self): self.assertEqual(calculate(E,'2.1.0',EARLY,'streaming')[0]['value'],'60.00')
    def test_v3_early(self): self.assertEqual(calculate(E,'3.0.0',EARLY,'streaming')[0]['value'],'75.00')
    def test_aligned(self): self.assertEqual(reconcile(calculate(E,'2.1.0',LATE,'batch'),calculate(E,'2.1.0',LATE,'streaming'))[0]['status'],'match')
    def test_cutoff(self): self.assertEqual(reconcile(calculate(E,'2.1.0',EARLY,'streaming'),calculate(E,'2.1.0',LATE,'batch'))[0]['status'],'different_cutoff')
    def test_conflict(self):
        with self.assertRaises(ValueError): canonical(E+[dict(E[0],status='FAILED')],LATE)
    def test_bad_status(self):
        with self.assertRaises(ValueError): canonical([dict(E[0],status='OTHER')],LATE)
    def test_missing_field(self):
        with self.assertRaises(ValueError): canonical([{}],LATE)
    def test_zero_denominator(self): self.assertIsNone(calculate([E[2]],'3.0.0',EARLY,'batch')[0]['value'])
    def test_drift(self):
        a=calculate(E,'2.1.0',LATE,'batch'); b=[dict(a[0],numerator=0)]; self.assertEqual(reconcile(a,b)[0]['status'],'drift')
    def test_sql_components(self):
        db=sqlite3.connect(':memory:'); db.execute('CREATE TABLE payment_attempts_canonical(window_start TEXT,merchant_id TEXT,payment_method TEXT,country TEXT,status TEXT)')
        db.executemany('INSERT INTO payment_attempts_canonical VALUES (?,?,?,?,?)',[(*bucket(e),e['status']) for e in canonical(E,EARLY)])
        for v in SPEC['versions']:
            for engine in ('spark','flink'):
                row=db.execute(compile_sql(v,engine)).fetchone(); expected=calculate(E,v,EARLY,'batch')[0]; self.assertEqual(row[4:6],(expected['numerator'],expected['denominator']))
        db.close()
if __name__=='__main__': unittest.main()
