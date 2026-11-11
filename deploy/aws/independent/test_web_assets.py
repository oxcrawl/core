import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
import publish_web_assets as web

IMAGE = '123456789012.dkr.ecr.ap-northeast-1.amazonaws.com/crawl4rs-web@sha256:'
KEY = 'f' * 64

class StaticPublicationTest(unittest.TestCase):
    def assets(self, directory, content='first'):
        (directory / 'index.html').write_text('<script src="site.js?v=old"></script><link href="site.css?v=old">')
        (directory / 'site.js').write_text(content)
        (directory / 'site.css').write_text('body{}')

    def test_atomic_switch_retains_immutable_urls_and_rejects_stale_release(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            first, second = 'a' * 64, 'b' * 64
            runtime = {'Config': {'Image': IMAGE + first}, 'Mounts': [{'Destination': '/usr/share/nginx', 'Source': str(root), 'RW': False}]}
            def extract(image, directory):
                self.assets(directory, 'first' if image.endswith(first) else 'second')
                web.validate_assets(directory)
            with patch.object(web, 'ROOT', root), patch.object(web, 'local_check', return_value=runtime), patch.object(web, 'extract', extract), patch.object(web, 'docker_json', return_value={'RootFS': {'Layers': ['base']}}), patch.object(web.subprocess, 'run'):
                self.assertEqual(web.publish(IMAGE + first, KEY, 0, True, ['base']), 0)
                self.assertEqual(web.publish(IMAGE + second, KEY, 2), 0)
                self.assertEqual((root / 'html/site.js').read_text(), 'second')
                self.assertEqual((root / 'html/__releases' / first / 'site.js').read_text(), 'first')
                self.assertIn('/__releases/' + second + '/site.js?v=old', (root / 'html/index.html').read_text())
                with patch.object(web, 'extract') as copy:
                    self.assertEqual(web.publish(IMAGE + second, KEY, 3), 0)
                    copy.assert_not_called()
                with self.assertRaises(ValueError): web.publish(IMAGE + first, KEY, 1)

    def test_failed_origin_check_rolls_back_the_visible_release(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for digest in ['a' * 64, 'b' * 64]:
                directory = root / 'releases' / digest
                directory.mkdir(parents=True)
                self.assets(directory)
                web.version_html(directory, digest)
            web.activate(root, 'a' * 64)
            web.save(root / 'state.json', {'runtime_key': KEY, 'runtime_image': IMAGE + 'a' * 64, 'serial': 0})
            runtime = {'Config': {'Image': IMAGE + 'a' * 64}, 'Mounts': [{'Destination': '/usr/share/nginx', 'Source': str(root), 'RW': False}]}
            with patch.object(web, 'ROOT', root), patch.object(web, 'local_check', side_effect=[runtime, RuntimeError('bad origin')]):
                with self.assertRaises(RuntimeError): web.publish(IMAGE + 'b' * 64, KEY, 1)
            self.assertEqual(os.readlink(root / 'html'), 'releases/' + 'a' * 64)

    def test_rejects_image_symlinks_and_missing_assets(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            with self.assertRaises(ValueError): web.validate_assets(directory)
            self.assets(directory)
            (directory / 'escape').symlink_to('/etc/passwd')
            with self.assertRaises(ValueError): web.validate_assets(directory)
        with self.assertRaises(ValueError): web.publish('untrusted:latest', KEY, 0)

if __name__ == '__main__': unittest.main()
