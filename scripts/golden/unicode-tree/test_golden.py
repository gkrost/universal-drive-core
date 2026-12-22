"""Tests of golden.py's run wait and report, with a fake daemon view: no daemon, mount or account.

  python3 -I -m unittest discover -s scripts/golden/unicode-tree -p 'test_*.py' -v
"""
import importlib.util
import json
import os
import select
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

HERE = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location('golden', HERE / 'golden.py')
golden = importlib.util.module_from_spec(spec)
spec.loader.exec_module(golden)

PREFIX = '/_INBOX/golden-unicode-v3'
MANIFEST = '#manifest\nD\t-\t-\t-\tboth\td\td\nF\t0\t-\t-\tboth\td/empty.bin\td/empty.bin\nF\t3\t-\t-\tboth\td/ok.bin\td/ok.bin\n'


class FakeIpc:
    """hydration.list over a fixed set of rows: path -> flags."""
    def __init__(self, rows):
        self.rows = rows

    def request(self, req):
        p = req['prefix']
        out = []
        for path, e in self.rows.items():
            if path.rsplit('/', 1)[0] == p:
                out.append(dict(path=path, **e))
        return {'ok': True, 'entries': out}


def rows(**over):
    base = {PREFIX + '/d': {'folder': True},
            PREFIX + '/d/empty.bin': {'size': 0, 'remote_id': 'r1'},
            PREFIX + '/d/ok.bin': {'size': 3, 'remote_id': 'r2'}}
    base.update(over)
    return base


class WaitTest(unittest.TestCase):
    def run_wait(self, row_set):
        """(findings or None if the wait went to sleep, number of sleeps)"""
        class Slept(Exception):
            pass

        def sleep(_):
            raise Slept()
        with tempfile.TemporaryDirectory() as t:
            man = Path(t) / 'manifest.tsv'
            man.write_text(MANIFEST, encoding='utf-8')
            with mock.patch.object(golden.time, 'sleep', side_effect=sleep):
                try:
                    return golden.daemon_findings(FakeIpc(row_set), PREFIX, man, watch=True, timeout=600, log=lambda m: None), 0
                except Slept:
                    return None, 1

    def test_failed_row_ends_the_wait_without_sleeping(self):
        failed = rows(**{PREFIX + '/d/empty.bin': {'size': 0, 'error': 'plan_limit', 'pending_upload': True}})
        f, slept = self.run_wait(failed)
        self.assertEqual(0, slept, 'the wait slept although the only unfinished row had failed')
        self.assertIn(f'ERROR    {PREFIX}/d/empty.bin', f)

    def test_pending_row_still_waits(self):
        pending = rows(**{PREFIX + '/d/ok.bin': {'size': 3, 'pending_upload': True}})
        f, slept = self.run_wait(pending)
        self.assertEqual(1, slept, 'a row that is still pending must keep the wait going')


class LayoutTest(unittest.TestCase):
    """golden-unicode-v3: the file types, the content that agrees with its extension or not, and the path budget."""

    @classmethod
    def setUpClass(cls):
        cls.sid, cls.rows, cls.manifest = golden.build_plan(HERE / 'layout.json')
        cls.spec = json.loads((HERE / 'layout.json').read_text(encoding='utf-8'))
        cls.files = {r['path']: r for r in cls.rows if r['kind'] == 'F'}

    def layout_with(self, files, **over):
        spec = dict(self.spec, nodes=[{'dir': ['t'], 'files': files}], **over)
        path = Path(self._tmp.name) / 'layout.json'
        path.write_text(json.dumps(spec), encoding='utf-8')
        return path

    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)

    def test_the_id_is_v3(self):
        self.assertEqual('golden-unicode-v3', self.sid)
        self.assertTrue(self.manifest.startswith(b'#golden-unicode-v3 manifest:'))

    def test_every_extension_of_the_list_has_a_file(self):
        extensions = ('html htm xhtml mht mhtml svg xml json css js md csv tsv lnk url library-ms search-ms searchConnector-ms theme ini '
                      'exe dll com scr cpl msi msix appx bat cmd ps1 psm1 vbs wsf reg jar txt rtf pdf doc docx xls xlsx ppt pptx odt ods one '
                      'zip 7z rar cab tar gz iso vhd vhdx jpg jpeg png gif webp heic bmp ico tif mp3 wav m4a flac mp4 mov mkv avi '
                      'eml msg ics vcf sln csproj kt py sh').split()
        have = {p.rsplit('.', 1)[1] for p in self.files if p.startswith('types/') and '.' in p.rsplit('/', 1)[1][1:]}
        self.assertEqual([], [e for e in extensions if e not in have])
        for name in ('desktop.ini', '.gitignore', 'noextension'):
            self.assertIn(f'types/' + ('shell' if name == 'desktop.ini' else 'development') + '/' + name, self.files)

    def test_content_that_agrees_with_its_extension_and_content_that_does_not(self):
        c = 'types/content-vs-extension/'
        self.assertTrue(self.files[c + 'agrees.html']['data'].startswith(b'<!DOCTYPE html>'))
        self.assertTrue(self.files[c + 'html-text.txt']['data'].startswith(b'<!DOCTYPE html>'))
        self.assertFalse(self.files[c + 'binary-bytes.html']['data'].startswith(b'<'))
        self.assertEqual(0, self.files[c + 'empty.html']['size'])
        for case in ('upper.HTML', 'mixed.Html'):
            self.assertEqual(self.files[c + 'agrees.html']['data'], self.files[c + case]['data'])
        self.assertTrue(self.files['types/media/sample.png']['data'].startswith(b'\x89PNG\r\n\x1a\n'))
        self.assertEqual(b'PK\x05\x06', self.files['types/documents/sample.docx']['data'][:4])

    def test_no_path_is_over_the_budget_except_the_marked_hazards(self):
        budget, marked = self.spec['maxPathUnits'], self.spec['longPathHazards']
        self.assertEqual(160, budget)
        self.assertEqual(['hazards/deep-and-long-path', 'hazards/long-names'], marked)
        paths = [r['path'] for r in self.rows]
        for hazard in marked:
            self.assertTrue(any(p.startswith(hazard + '/') for p in paths), f'{hazard} is not in the tree')
        for path in paths:
            if not any(path == h or path.startswith(h + '/') for h in marked):
                self.assertLessEqual(len(path.encode('utf-16-le')) // 2, budget, golden.to_ascii(path))

    def test_a_path_over_the_budget_fails_unless_it_is_marked(self):
        long_name = {'name': 'x' * 160 + '.txt', 'text': 'x'}
        with self.assertRaisesRegex(SystemExit, 'UTF-16 code units'):
            golden.build_plan(self.layout_with([long_name], longPathHazards=[]))
        golden.build_plan(self.layout_with([long_name], longPathHazards=['t']))
        astral = {'name': '\U0001F431' * 80 + '.txt', 'text': 'x'}  # 80 emoji are 160 code units, plus the rest of the path
        with self.assertRaisesRegex(SystemExit, 'UTF-16 code units'):
            golden.build_plan(self.layout_with([astral], longPathHazards=[]))

    def test_hex_is_the_content(self):
        _, rows, _ = golden.build_plan(self.layout_with([{'name': 'a.bin', 'hex': '89 50 4e 47'}]))
        self.assertEqual(b'\x89PNG', [r for r in rows if r['kind'] == 'F'][0]['data'])

    def test_the_manifest_names_the_budget_and_the_marked_hazards(self):
        line = self.manifest.decode('utf-8').split('\n')[1]
        self.assertEqual('#path budget: 160 UTF-16 code units; long-path hazards (exempt): hazards/deep-and-long-path hazards/long-names', line)


class VerdictTest(unittest.TestCase):
    def test_failed_rows_are_reported_failed_not_settled(self):
        label, code = golden.upload_verdict(['ERROR    a', 'ERROR    b'], classified=False)
        self.assertEqual('FAILED 2', label)
        self.assertEqual(1, code)

    def test_failed_rows_with_expected_file_leave_the_exit_to_compare(self):
        self.assertEqual(('FAILED 1', 0), golden.upload_verdict(['ERROR    a'], classified=True))

    def test_exit_2_only_for_pending_rows(self):
        self.assertEqual(('NOT SETTLED (1 pending), FAILED 1', 2), golden.upload_verdict(['PENDING  a', 'ERROR    b'], classified=True))
        self.assertEqual(('settled', 0), golden.upload_verdict(['SIZE     a: expected 1, daemon says 2'], classified=False))


class OutputTest(unittest.TestCase):
    def test_progress_line_is_visible_before_the_process_ends(self):
        child = ('import sys; sys.path.insert(0, %r); import golden; golden.cmd_generate = lambda a: (print("step 1"), sys.stdin.read())[1]; '
                 'sys.argv = ["golden", "generate"]; golden.main()' % str(HERE))
        env = {k: v for k, v in os.environ.items() if k != 'PYTHONUNBUFFERED'}
        p = subprocess.Popen([sys.executable, '-c', child], stdin=subprocess.PIPE, stdout=subprocess.PIPE, env=env, text=True)
        try:
            ready, _, _ = select.select([p.stdout], [], [], 10)
            self.assertTrue(ready, 'stdout is block-buffered: "step 1" did not arrive while the process was running')
            self.assertEqual('step 1\n', p.stdout.readline())
        finally:
            p.stdin.close()
            p.wait(timeout=10)


if __name__ == '__main__':
    unittest.main()
