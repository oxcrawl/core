import unittest
from pathlib import Path

from english_report import Definitions, category, read


class EvidenceTests(unittest.TestCase):
    def test_gfm_definition_link_evidence_distinguishes_literal_from_html(self):
        before = Definitions('<dl><dt>Array</dt><dd>[map](https://example.com/map) &lt;dl&gt;nested&lt;/dl&gt;</dd></dl>')
        after = Definitions('<dl><dt>Array</dt><dd><a href="https://example.com/map">map</a><dl><dt>Result</dt><dd>array</dd></dl></dd></dl>')
        self.assertEqual(before.literal_markdown_links, 1)
        self.assertEqual(before.counts['clickable_links'], 0)
        self.assertEqual(after.literal_markdown_links, 0)
        self.assertEqual(after.counts['clickable_links'], 1)
        self.assertEqual(after.counts['dl'], 2)

    def test_successful_page_with_denied_subresource_is_not_a_failed_document(self):
        result = {'success': True, 'markdown': {'raw_markdown': 'Actual article'},
                  'execution': {'attempts': [{'error': 'robots denied optional image'}]}}
        self.assertEqual(category(result, Path('.')), 'acquired')

    def test_empty_success_and_investigation_budget_are_separate_categories(self):
        self.assertEqual(category({'success': True}, Path('.')), 'empty_content')
        self.assertEqual(category({'success': False, 'error_message': 'policy denied: benchmark browser request budget exhausted'}, Path('.')), 'investigation_budget_exhausted')

    def test_manifest_covers_thirty_sites_with_three_distinct_pages(self):
        from collections import Counter
        manifest = read(Path(__file__).with_name('english-sites.json'))
        sites = Counter(s['site'] for s in manifest if s['kind'] != 'control')
        self.assertEqual(len(sites), 30)
        self.assertEqual(set(sites.values()), {3})
        self.assertEqual(len({s['id'] for s in manifest}), len(manifest))
        self.assertEqual(len({s['url'] for s in manifest}), len(manifest))
        self.assertEqual(sum(s['kind'] == 'control' for s in manifest), 3)


if __name__ == '__main__':
    unittest.main()
