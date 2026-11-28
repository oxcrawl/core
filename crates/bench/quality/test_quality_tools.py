import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from diagnose import browser_resource_failures, diagnose
from evaluate import MediaInventory, evaluate, metric


class QualityToolsTests(unittest.TestCase):
    def test_no_reference_items_are_not_a_perfect_score(self):
        self.assertIsNone(metric([], ['https://example.com/a'])['rate'])

    def test_hidden_responsive_candidates_are_valid_network_images(self):
        inventory = MediaInventory('https://example.com/docs/')
        inventory.feed('<picture hidden><source srcset="../a,wide.webp 1x, ../a@2.webp 2x"><img src="../a.webp"></picture>')
        self.assertIn('https://example.com/a,wide.webp', inventory.urls)
        self.assertIn('https://example.com/a@2.webp', inventory.urls)

    def test_timeout_is_not_reported_as_empty_source(self):
        result = {'url':'https://example.com/page','success':False,'error_message':'page deadline expired',
                  'execution':{'error_stage':'acquisition','started_at_ms':1,'finished_at_ms':30001,
                               'attempts':[{'mode':'browser','url':'https://example.com/page','status':None,'error':None}]},
                  'markdown':{'raw_markdown':''}}
        with TemporaryDirectory() as directory:
            d = diagnose(result,Path(directory))
        self.assertEqual(d['category'],'deadline')
        self.assertEqual(d['elapsed_ms'],30000)
        self.assertEqual(d['no_markdown_reason'],'page deadline expired')
        self.assertIsNone(d['final_url'])
        self.assertIn('do not infer',d['uncertainty'])

    def test_browser_failures_use_session_and_request_id(self):
        def sent(session, url):
            return {"method": "Network.requestWillBeSent", "sessionId": session,
                    "params": {"requestId": "1", "request": {"url": url}}}
        events = [
            sent("page", "https://example.com/old-script"),
            sent("page", "https://example.com/current-script?private=value"),
            sent("frame", "https://example.com/iframe-script"),
            {"method": "Network.loadingFailed", "sessionId": "page",
             "params": {"requestId": "1", "type": "Script", "errorText": "net::ERR_FAILED"}},
        ]
        failures = browser_resource_failures(events)
        self.assertEqual(failures, [{
            "resource_type": "Script", "url": "https://example.com/current-script",
            "error": "net::ERR_FAILED", "blocked_reason": None, "canceled": False,
        }])


if __name__=='__main__':
    unittest.main()
