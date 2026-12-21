"""The pages repeat a header, a footer and the release versions by hand; these tests keep the copies in step.

Header and footer: after every link is resolved to its path on the site and aria-current is dropped, each content page
carries the same markup. Versions: site/release.json is the source (scripts/site/release.py renders it into the pages):
the entry whose badge says "latest" and the entry marked "upcoming" on the release notes page, the home, install and
Android pages, the notes' own lead and contents, and the README's "the latest is" line name the same ones.
"""
import pathlib
import re
import sys
import tempfile
import unittest
from urllib.parse import urljoin

sys.path.insert(0, str(pathlib.Path(__file__).parent))
import release

SITE = pathlib.Path(__file__).resolve().parents[2] / 'site'
README = SITE.parent / 'README.md'
RELEASE = release.load(SITE)
BASE = 'https://site.invalid'
CONTENT = {'index.html': '/', 'install/index.html': '/install/', 'releases/index.html': '/releases/', 'android.html': '/android.html'}


def read(rel):
    """The page as the build renders it from site/release.json."""
    return release.render((SITE / rel).read_text(encoding='utf-8'), RELEASE, rel)


def block(rel, pattern):
    match = re.search(pattern, read(rel), re.S)
    if not match:
        raise AssertionError(f'{rel}: no match for {pattern}')
    return match.group(0)


def normalized(rel, pattern):
    """The block with each href/src resolved against the page's own path, and the page-specific aria-current removed."""
    page_url = BASE + CONTENT[rel]

    def resolve(m):
        target = urljoin(page_url, m.group(2))
        if target.startswith(BASE):
            target = target[len(BASE):]
        return f'{m.group(1)}="{target}"'

    text = block(rel, pattern).replace(' aria-current="page"', '')
    return re.sub(r'\b(href|src)="([^"]*)"', resolve, text)


class SharedChromeTest(unittest.TestCase):
    def assert_same_everywhere(self, pattern):
        reference = normalized('index.html', pattern)
        for rel in CONTENT:
            with self.subTest(page=rel):
                self.assertEqual(reference, normalized(rel, pattern))

    def test_every_content_page_has_the_same_header(self):
        self.assert_same_everywhere(r'<header class="site-head">.*?</header>')

    def test_every_content_page_has_the_same_footer(self):
        self.assert_same_everywhere(r'<footer class="site-foot">.*?</footer>')

    def test_each_page_marks_only_itself_current(self):
        for rel, path in CONTENT.items():
            with self.subTest(page=rel):
                current = re.findall(r'<a href="([^"]*)" aria-current="page"', read(rel))
                nav = re.findall(r'href="([^"]*)"', block(rel, r'<nav class="site-nav".*?</nav>'))
                if rel == 'index.html' or path not in {urljoin(BASE + path, h)[len(BASE):] for h in nav}:
                    self.assertEqual([], current)
                else:
                    self.assertEqual(1, len(current))
                    self.assertEqual(path, urljoin(BASE + path, current[0])[len(BASE):])


class ReleaseFileTest(unittest.TestCase):
    def test_the_pages_say_what_release_json_says(self):
        self.assertIsNotNone(RELEASE, 'site/release.json is missing')
        with tempfile.TemporaryDirectory() as directory:
            for rel in ('index.html', 'install/index.html', 'releases/index.html', 'android.html'):
                target = pathlib.Path(directory) / rel
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_text(read(rel), encoding='utf-8')
            self.assertEqual([], release.problems(directory, RELEASE))

    def test_the_readme_names_the_latest_release(self):
        self.assertEqual([], release.readme_problems(README, RELEASE))


class VersionStringsTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        notes = read('releases/index.html')
        articles = re.findall(r'<article class="release([^"]*)" id="v([0-9.]+)"(.*?)</article>', notes, re.S)
        cls.latest = [v for _, v, body in articles if '<span class="badge ok">Released · latest</span>' in body]
        cls.upcoming = [v for classes, v, _ in articles if 'upcoming' in classes.split()]
        cls.notes = notes

    def test_exactly_one_latest_and_at_most_one_upcoming(self):
        self.assertEqual(1, len(self.latest), f'entries marked latest: {self.latest}')
        self.assertLessEqual(len(self.upcoming), 1)
        self.assertNotIn(self.latest[0], self.upcoming)

    def test_the_notes_lead_and_contents_name_them(self):
        latest = self.latest[0]
        self.assertIn(f'The latest signed download is v{latest}', self.notes)
        self.assertIn(f'Install and verify v{latest}</a>', self.notes)
        self.assertIn(f'<a href="#v{latest}">v{latest} · latest</a>', self.notes)
        for version in self.upcoming:
            self.assertIn(f'<a href="#v{version}">v{version} · upcoming</a>', self.notes)
            self.assertIn(f'compare/v{latest}...main', self.notes)

    def test_home_page_names_them(self):
        home = read('index.html')
        latest = self.latest[0]
        self.assertIn(f'<span class="what">Latest signed</span><a href="releases/#v{latest}">v{latest}</a>', home)
        nxt = re.findall(r'<span class="what">Next</span><a href="releases/#v([0-9.]+)">v([0-9.]+)</a>', home)
        self.assertEqual([(v, v) for v in self.upcoming], nxt)

    def test_install_page_names_the_latest(self):
        install = read('install/index.html')
        latest = self.latest[0]
        self.assertEqual([latest], re.findall(r'(?:^|<code>)ver=([0-9.]+)$', install, re.M))
        self.assertIn(f'Signed Java jar (v{latest})', install)
        self.assertEqual({latest}, set(re.findall(r'releases/tag/v([0-9.]+)', install)))
        self.assertIn(f'unidrive-{latest}.bom.json', install)

    def test_android_page_names_the_latest(self):
        self.assertIn(f'the latest is v{self.latest[0]}', read('android.html'))


if __name__ == '__main__':
    unittest.main()
