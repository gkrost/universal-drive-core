import contextlib
import json
import pathlib
import runpy
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch


BUILD = pathlib.Path(__file__).with_name('build.py')


class BuildTest(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = pathlib.Path(self.directory.name)
        self.source = self.root / 'site'
        self.source.mkdir()
        (self.source / 'index.html').write_text('<span data-build>development</span>', encoding='utf-8')
        self.enterContext(contextlib.chdir(self.root))

    def build(self, target):
        with patch.object(sys, 'argv', [str(BUILD), str(target)]):
            runpy.run_path(str(BUILD), run_name='__main__')

    def test_nested_output_is_rejected_before_copying(self):
        # Stop an unsafe copy before it can recursively consume disk space.
        with patch('shutil.copytree', side_effect=AssertionError('copy attempted')) as copy:
            with self.assertRaisesRegex(SystemExit, 'outside'):
                self.build('site/../site/output')
            copy.assert_not_called()
        self.assertFalse((self.source / 'output').exists())

    def test_git_failure_does_not_leave_output(self):
        with patch('subprocess.check_output', side_effect=subprocess.CalledProcessError(128, 'git')):
            with self.assertRaises(subprocess.CalledProcessError):
                self.build('output')
        self.assertFalse((self.root / 'output').exists())

    def test_existing_output_is_preserved(self):
        target = self.root / 'output'
        target.mkdir()
        (target / 'keep').write_bytes(b'existing')
        with self.assertRaisesRegex(SystemExit, 'already exists'):
            self.build(target)
        self.assertEqual(b'existing', (target / 'keep').read_bytes())

    def test_build_stamps_pages_and_preserves_static_bytes(self):
        (self.source / '.well-known').mkdir()
        (self.source / '.well-known/security.txt').write_bytes(b'contact\n')
        (self.source / '.nojekyll').touch()
        (self.source / 'install').mkdir()
        key = self.source / 'install/unidrive-releases.gpg'
        key.write_bytes(b'public key\r\n')
        with patch('subprocess.check_output', return_value='abcdef123456\n'):
            self.build('output')
        target = self.root / 'output'
        self.assertIn('abcdef123456 · built ', (target / 'index.html').read_text(encoding='utf-8'))
        self.assertEqual('<span data-build>development</span>', (self.source / 'index.html').read_text(encoding='utf-8'))
        self.assertEqual(key.read_bytes(), (target / 'install/unidrive-releases.gpg').read_bytes())
        self.assertEqual(b'contact\n', (target / '.well-known/security.txt').read_bytes())
        self.assertTrue((target / '.nojekyll').is_file())

    def test_build_renders_release_json_and_does_not_publish_it(self):
        release = {'version': '0.0.9', 'date': '2026-12-18', 'previous': '0.0.8', 'upcoming': None, 'assets': [f'unidrive-{{version}}.jar{suffix}' for suffix in ('', '.asc', '.sha256', '.sha256.asc')]}
        (self.source / 'release.json').write_text(json.dumps(release), encoding='utf-8')
        (self.source / 'index.html').write_text('v{{version}} {{date}} <span data-build>development</span>', encoding='utf-8')
        for name in ('install/index.html', 'releases/index.html', 'android.html'):
            (self.source / name).parent.mkdir(exist_ok=True)
            (self.source / name).write_text('x', encoding='utf-8')
        with patch('subprocess.check_output', return_value='abcdef123456\n'):
            with self.assertRaisesRegex(SystemExit, 'disagree'):
                self.build('output')  # the pages do not carry the release the file names
        self.assertFalse((self.root / 'output').exists())

    def test_build_fails_on_a_placeholder_the_file_cannot_fill(self):
        release = {'version': '0.0.9', 'date': '2026-12-18', 'previous': '0.0.8', 'upcoming': None, 'assets': [f'unidrive-{{version}}.jar{suffix}' for suffix in ('', '.asc', '.sha256', '.sha256.asc')]}
        (self.source / 'release.json').write_text(json.dumps(release), encoding='utf-8')
        (self.source / 'index.html').write_text('{{upcoming}}', encoding='utf-8')
        with patch('subprocess.check_output', return_value='abcdef123456\n'):
            with self.assertRaisesRegex(SystemExit, 'no value'):
                self.build('output')
        self.assertFalse((self.root / 'output').exists())

    def test_build_writes_the_language_folder_and_stamps_the_copy(self):
        # The stamp is what the build writes, whatever a translation puts around it; the tables are not published.
        (self.source / 'i18n').mkdir()
        table = {'lang': 'xx', 'name': 'Tëst', 'name_en': 'Test', 'strings': {'development': 'Entwicklung'}}
        (self.source / 'i18n' / 'xx.json').write_text(json.dumps(table), encoding='utf-8')
        with patch('subprocess.check_output', return_value='abcdef123456\n'):
            self.build('output')
        copy = (self.root / 'output/xx/index.html').read_text(encoding='utf-8')
        self.assertEqual('<span data-build>abcdef123456 · built ', copy[:len('<span data-build>abcdef123456 · built ')])
        self.assertFalse((self.root / 'output/i18n').exists())


if __name__ == '__main__':
    unittest.main()
