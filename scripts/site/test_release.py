"""site/release.json and its renderer (scripts/site/release.py): the file is validated, the placeholders are filled in,
a page that disagrees with the file fails, and a table's date format writes the date in its own language."""
import json
import pathlib
import shutil
import tempfile
import unittest

import release

SITE = pathlib.Path(__file__).resolve().parents[2] / 'site'
FILE = {
    'version': '0.0.9', 'date': '2026-12-18', 'previous': '0.0.8', 'upcoming': None,
    'assets': ['unidrive-{version}.jar', 'unidrive-{version}.bom.json'],
}
INDONESIAN = ['Jan', 'Feb', 'Mar', 'Apr', 'Mei', 'Jun', 'Jul', 'Agu', 'Sep', 'Okt', 'Nov', 'Des']


def folder_with(data):
    directory = tempfile.TemporaryDirectory()
    (pathlib.Path(directory.name) / 'release.json').write_text(json.dumps(data), encoding='utf-8')
    return directory


class FileTest(unittest.TestCase):
    def test_the_real_file_loads(self):
        data = release.load(SITE)
        self.assertRegex(data['version'], r'^\d+\.\d+\.\d+$')

    def test_jar_and_sidecars_match_release(self):
        data = release.load(SITE)
        data['assets'][0] = 'unidrive-0.0.1.jar'
        with folder_with(data) as directory, self.assertRaisesRegex(SystemExit, 'assets'):
            release.load(directory)

    def test_pages_require_the_promised_inventory(self):
        data = release.load(SITE)
        data['assets'] = [name for name in data['assets'] if not name.endswith('.bom.json')]
        for page in ('install/index.html', 'releases/index.html'):
            with self.subTest(page=page), self.assertRaisesRegex(SystemExit, 'bom'):
                release.render((SITE / page).read_text(encoding='utf-8'), data)

    def test_a_folder_without_the_file_has_no_release(self):
        with tempfile.TemporaryDirectory() as directory:
            self.assertIsNone(release.load(directory))

    def test_a_bad_file_fails_with_its_name(self):
        bad = [FILE | {'version': '0.9'}, FILE | {'date': '18 December'}, FILE | {'previous': '0.0.9'},
               FILE | {'upcoming': '0.0.9'}, FILE | {'assets': []}, {k: v for k, v in FILE.items() if k != 'date'},
               FILE | {'extra': 1}, FILE | {'assets': ['a.bom.json', 'b.bom.json']}]
        for data in bad:
            with self.subTest(data=data), folder_with(data) as directory:
                with self.assertRaisesRegex(SystemExit, 'release.json'):
                    release.load(directory)


class RenderTest(unittest.TestCase):
    def test_every_placeholder_is_filled_in(self):
        text = '{{version}} {{vid}} {{previous}} {{date}} {{ bom }} <ul>{{assets}}</ul>'
        self.assertEqual('0.0.9 009 0.0.8 18 December 2026 unidrive-0.0.9.bom.json '
                         '<ul><li>unidrive-0.0.9.jar</li><li>unidrive-0.0.9.bom.json</li></ul>', release.render(text, FILE))

    def test_a_placeholder_the_file_cannot_fill_fails(self):
        for text in ('{{upcoming}}', '{{nope}}'):
            with self.subTest(text=text), self.assertRaisesRegex(SystemExit, 'no value'):
                release.render(text, FILE)
        with self.assertRaisesRegex(SystemExit, 'no value'):
            release.render('{{bom}}', FILE | {'assets': ['unidrive-{version}.jar']})
        self.assertEqual('0.0.10', release.render('{{upcoming}}', FILE | {'upcoming': '0.0.10'}))


class DateTest(unittest.TestCase):
    def test_the_dates_of_the_ten_tables_for_18_december_2026(self):
        # The strings the tables held by hand before the date came from release.json.
        written = {'bn': '১৮ ডিসেম্বর ২০২৬', 'hi': '18 दिसंबर 2026', 'id': '18 Desember 2026', 'ja': '2026年12月18日',
                   'ko': '2026년 12월 18일', 'ta': 'டிசம்பர் 18, 2026', 'th': '18 ธันวาคม 2026', 'ur': '18 دسمبر 2026',
                   'vi': 'Ngày 18 tháng 12 năm 2026', 'zh': '2026 年 12 月 18 日'}
        for path in sorted((SITE / 'i18n').glob('*.json')):
            with self.subTest(language=path.stem):
                table = json.loads(path.read_text(encoding='utf-8'))
                self.assertEqual(written[path.stem], release.translated_date(FILE, table))

    def test_another_month_and_the_numbers(self):
        may = FILE | {'date': '2027-05-05'}
        self.assertEqual('5 Mei 2027', release.translated_date(may, {'date_format': '{day} {month} {year}', 'months': INDONESIAN}))
        self.assertEqual('2027年5月5日', release.translated_date(may, {'date_format': '{year}年{month}月{day}日'}))
        self.assertEqual('٥ ٥ ٢٠٢٧', release.translated_date(may, {'date_format': '{day} {month} {year}', 'digits': '٠١٢٣٤٥٦٧٨٩'}))
        self.assertIsNone(release.translated_date(FILE, {}))

    def test_every_table_has_a_date_format_and_whole_month_and_digit_lists(self):
        for path in sorted((SITE / 'i18n').glob('*.json')):
            table = json.loads(path.read_text(encoding='utf-8'))
            with self.subTest(language=path.stem):
                self.assertIn('date_format', table)
                if 'months' in table:
                    self.assertEqual(12, len(set(table['months'])))
                if 'digits' in table:
                    self.assertEqual(10, len(set(table['digits'])))

    def test_a_table_is_expanded_for_the_release(self):
        language = {'strings': {'Signed Java jar (v{{version}})': 'Jar (v{{version}})'}, 'date_format': '{day}.{month}.{year}'}
        out = release.for_table(language, FILE, {'18 December 2026': 'index.html'})
        self.assertEqual({'Signed Java jar (v0.0.9)': 'Jar (v0.0.9)', '18 December 2026': '18.12.2026'}, out['strings'])
        # Without a page that carries the date there is nothing to translate: no stale piece is added.
        self.assertNotIn('18 December 2026', release.for_table(language, FILE, {})['strings'])


class DisagreementTest(unittest.TestCase):
    """The real pages, rendered, are the reference; a hand-written change in one of them is what must fail."""

    def setUp(self):
        self.data = release.load(SITE)
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = pathlib.Path(self.directory.name) / 'site'
        shutil.copytree(SITE, self.root, ignore=shutil.ignore_patterns('i18n', 'release.json'))
        release.render_tree(self.root, self.data)

    def change(self, rel, old, new):
        path = self.root / rel
        text = path.read_text(encoding='utf-8')
        self.assertIn(old, text)
        path.write_text(text.replace(old, new, 1), encoding='utf-8')

    def test_the_rendered_site_agrees(self):
        self.assertEqual([], release.problems(self.root, self.data))

    def test_a_hand_written_page_that_names_another_version_fails(self):
        v = self.data['version']
        for rel, old, new in (
            ('android.html', f'the latest is v{v}', 'the latest is v0.0.1'),
            ('index.html', f'<a href="releases/#v{v}">v{v}</a>', '<a href="releases/#v0.0.1">v0.0.1</a>'),
            ('install/index.html', f'ver={v}', 'ver=0.0.1'),
            ('install/index.html', f'Signed Java jar (v{v})', 'Signed Java jar (v0.0.1)'),
            ('releases/index.html', f'The latest signed download is v{v}', 'The latest signed download is v0.0.1'),
            ('releases/index.html', '<span class="badge ok">Released · latest</span>', '<span class="badge">Released</span>'),
        ):
            with self.subTest(page=rel, old=old):
                self.setUp()
                self.change(rel, old, new)
                self.assertTrue(release.problems(self.root, self.data), f'{rel}: {old} -> {new}')

    def test_another_date_or_an_asset_list_that_differs_fails(self):
        self.change('releases/index.html', '<dt>Date</dt><dd>' + release.english_date(self.data), '<dt>Date</dt><dd>1 January 2026')
        self.assertTrue(any('Date' in p for p in release.problems(self.root, self.data)))
        self.setUp()
        self.change('releases/index.html', '<ul class="assets">', '<ul class="assets"><li>extra.jar</li>')
        self.assertTrue(any('assets' in p for p in release.problems(self.root, self.data)))

    def test_an_upcoming_release_needs_its_entry_and_its_strip(self):
        problems = release.problems(self.root, self.data | {'upcoming': '0.0.10'})
        self.assertTrue(any('upcoming' in p for p in problems), problems)

    def test_the_readme_line(self):
        readme = self.root / 'README.md'
        readme.write_text('Releases (the latest is v0.0.1, a preview).', encoding='utf-8')
        self.assertTrue(release.readme_problems(readme, self.data))
        readme.write_text(f'Releases (the latest is v{self.data["version"]}, a preview).', encoding='utf-8')
        self.assertEqual([], release.readme_problems(readme, self.data))


if __name__ == '__main__':
    unittest.main()
