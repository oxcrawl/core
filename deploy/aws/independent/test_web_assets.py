import json
import os
from pathlib import Path
import tempfile
import hashlib
import subprocess
import tarfile
import unittest
from unittest.mock import patch
import publish_web_assets as web
from configure_static_routes import update

IMAGE = '723743794130.dkr.ecr.ap-northeast-1.amazonaws.com/crawl4rs-web@sha256:'
KEY = 'f' * 64

class StaticPublicationTest(unittest.TestCase):
    def test_origin_checks_asset_bytes_and_rejects_missing_assets(self):
        asset = b'actual browser asset'
        digest = hashlib.sha256(asset).hexdigest()[:16]
        html = ('<script src="/__releases/' + 'a' * 64 + '/site.js?v=' + digest + '"></script><link href="/__releases/' + 'a' * 64 + '/site.css?v=' + digest + '">').encode()
        def result(data): return subprocess.CompletedProcess([], 0, stdout=data)
        with patch.object(web, 'docker_json', return_value={'healthy': True}):
            with patch.object(web, 'run', side_effect=[result(b'web\n'), result(html), result(asset), result(asset)]):
                self.assertEqual(web.local_check(), {'healthy': True})
            with patch.object(web, 'run', side_effect=[result(b'web\n'), result(html), subprocess.CalledProcessError(8, 'wget')]):
                with self.assertRaises(subprocess.CalledProcessError): web.local_check()
            with patch.object(web, 'run', side_effect=[result(b'web\n'), result(html), result(b'wrong bytes')]):
                with self.assertRaises(ValueError): web.local_check()

    def test_production_whitelist_adds_restricted_versioned_assets_idempotently(self):
        template = 'server {\n    location = /site.css { try_files /site.css =444; }\n    location / { return 404; }\n}\n'
        configured = update(template * 2)
        self.assertEqual(configured.count('^/__releases/'), 2)
        self.assertIn('[a-f0-9]{64}/(?:site[.]js|admin[.]js|site[.]css)', configured)
        self.assertEqual(update(configured), configured)
        self.assertIn('location / { return 404; }', configured)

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

    def test_static_bundle_rejects_traversal_and_symlinks(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            stage = root / 'stage'
            stage.mkdir()
            for path, kind in (('../escape', tarfile.REGTYPE), ('link', tarfile.SYMTYPE)):
                archive = root / 'bad.tar'
                with tarfile.open(archive, 'w') as bundle:
                    member = tarfile.TarInfo(path)
                    member.type = kind
                    bundle.addfile(member)
                with self.assertRaisesRegex(ValueError, 'bundle member'):
                    web.extract_bundle(archive, stage)
            self.assertEqual(list(stage.iterdir()), [])
            self.assertFalse((root / 'escape').exists())

    def test_watchdog_restores_pending_bundle(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            previous, candidate = 'a' * 64, 'b' * 64
            web.activate(root, candidate)
            state = root / 'state.json'
            web.save(state, {'bundle_pending': True, 'previous': 'releases/' + previous})
            with patch.object(web, 'ROOT', root):
                web.recover()
                web.recover()
            self.assertEqual(os.readlink(root / 'html'), 'releases/' + previous)
            self.assertFalse(json.loads(state.read_text())['bundle_pending'])

    def test_static_bundle_rolls_back_after_failed_public_check(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            previous, candidate = 'a' * 64, 'b' * 64
            directory = root / 'releases' / previous
            directory.mkdir(parents=True)
            self.assets(directory)
            web.version_html(directory, previous)
            web.activate(root, previous)
            web.save(root / 'state.json', {'runtime_key': KEY, 'serial': 0})
            runtime = {'Config': {'Image': IMAGE + previous},
                       'Mounts': [{'Destination': '/usr/share/nginx', 'Source': str(root), 'RW': False}]}
            with patch.object(web, 'ROOT', root), patch.object(web, 'local_check', return_value=runtime), \
                 patch.object(web, 'download_bundle', side_effect=lambda _, directory: self.assets(directory)), \
                 patch.object(web, 'check_public_bundle', side_effect=RuntimeError('bad public check')):
                with self.assertRaisesRegex(RuntimeError, 'bad public check'):
                    web.publish(None, None, 1, bundle_digest=candidate)
            self.assertEqual(os.readlink(root / 'html'), 'releases/' + previous)

    def test_rejects_image_symlinks_and_missing_assets(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            with self.assertRaises(ValueError): web.validate_assets(directory)
            self.assets(directory)
            (directory / 'escape').symlink_to('/etc/passwd')
            with self.assertRaises(ValueError): web.validate_assets(directory)
        with self.assertRaises(ValueError): web.publish('untrusted:latest', KEY, 0)

if __name__ == '__main__': unittest.main()
