import tempfile
import unittest
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from monitor import Candidate, State, clean_component, parse_inline_periods


class MonitorTests(unittest.TestCase):
    def test_clean_component(self):
        self.assertEqual(clean_component('A/B:C*D?'), 'A_B_C_D_')

    def test_inline_quarter_period(self):
        html = b'''<html><xbrli:context id="q"><xbrli:period><xbrli:startDate>2025-04-01</xbrli:startDate><xbrli:endDate>2025-06-30</xbrli:endDate></xbrli:period></xbrli:context></html>'''
        self.assertEqual(parse_inline_periods(html, '2025-06-30', 70, 110), ['2025-04-01'])

    def test_state_dedup_requires_file(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            state = State(root)
            report = root / 'file.html'
            report.write_text('<html></html>', encoding='utf-8')
            candidate = Candidate('x','X','sec','sec:1','2025-01-01','2024-01-01','2024-12-31','10-K','https://example.test','.html',{})
            state.add(candidate, report)
            self.assertTrue(state.known('sec:1'))
            report.unlink()
            self.assertFalse(state.known('sec:1'))
            state.close()


if __name__ == '__main__':
    unittest.main()
