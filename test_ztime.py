import unittest
import tempfile
from pathlib import Path
from main import EngineConfig, TimeBucketZScore, Sample, EWMABaseline, save_state, load_state

class EngineTests(unittest.TestCase):
    def setUp(self):
        self.engine = TimeBucketZScore(EngineConfig())
    def train(self):
        for i in range(5):
            self.engine.classify(Sample(i, 10, 'cpu'))
    def test_constant(self):
        self.train()
        self.assertEqual(self.engine.classify(Sample(6,1000,'cpu')).severity,'critical')
        self.assertEqual(len(next(iter(self.engine.history_by_bucket.values()))),5)
    def test_warmup(self):
        self.engine.classify(Sample(0,10,'cpu'))
        self.assertEqual(self.engine.status,'warmup')
    def test_order(self):
        self.train()
        with self.assertRaises(ValueError):
            self.engine.classify(Sample(0,10,'cpu'))
    def test_isolation(self):
        self.train()
        self.assertIsNone(self.engine.classify(Sample(6,1000,'other')))
        self.assertEqual(self.engine.status,'warmup')
    def test_ewma(self):
        b=EWMABaseline(.25)
        b.push(10); b.push(14)
        self.assertAlmostEqual(b.mean,11)
        self.assertAlmostEqual(b.variance,3)
    def test_checkpoint(self):
        self.train()
        with tempfile.TemporaryDirectory() as d:
            p=Path(d)/'state.json'
            save_state(self.engine,p)
            restored=TimeBucketZScore(EngineConfig())
            load_state(restored,p)
            self.assertEqual(restored.classify(Sample(6,1000,'cpu')).severity,'critical')
            self.assertEqual(p.stat().st_mode & 0o777,0o600)
    def test_source_limit(self):
        e=TimeBucketZScore(EngineConfig(max_sources=1))
        e.classify(Sample(0,1,'a'))
        with self.assertRaises(ValueError):
            e.classify(Sample(0,1,'b'))

if __name__=='__main__': unittest.main()
