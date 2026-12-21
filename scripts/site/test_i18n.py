"""The translated pages keep the promises of scripts/site/i18n.py. A small site in a temporary folder stands for each
invariant of the mechanism; the last class holds the real tables and the real site to them."""
import contextlib
import io
import json
import pathlib
import posixpath
import re
import runpy
import shutil
import sys
import tempfile
import unittest
from unittest.mock import patch
from urllib.parse import urlsplit

import i18n
import release

HERE = pathlib.Path(__file__).resolve().parent
SITE = HERE.parents[1] / 'site'
CHECK = HERE / 'check.py'
# gkrost/unidrive-cli#1481: the product's former name, which only the release notes' past entries keep.
OLD_NAME = 'UniDrive'
HISTORY = re.compile(r'<article class="release" id="v0\.0\.6".*?</article>|<section class="prose" id="measurements".*?</section>', re.S)


def outside_history(html):
    """The page without the release notes' historical entries (v0.0.6 and the measurements)."""
    return HISTORY.sub('', html)
ORIGIN = 'https://unidrive.krost.org'
TRANSLATED = {'index.html', 'install/index.html'}

HEAD = ('<!doctype html>\n<html lang="en">\n<head>\n<meta charset="utf-8">\n'
        '<meta name="description" content="{description}">\n<meta property="og:title" content="{title}">\n'
        f'<meta property="og:url" content="{ORIGIN}{{path}}">\n<link rel="canonical" href="{ORIGIN}{{path}}">\n'
        '<title>{title}</title>\n<link rel="icon" href="{base}favicon.svg">\n<link rel="stylesheet" href="{base}style.css">\n'
        '</head>\n<body>\n<!-- a comment -->\n<a class="skip" href="#main">Skip to content</a>\n'
        '<header>\n  <a class="brand" href="{home}" translate="no">uni<small>drive</small></a>\n'
        '<nav aria-label="Main navigation">\n<ul>\n<li><a href="{base}#how">Engine</a></li>\n'
        '<li><a href="{base}install/" aria-current="page">Install</a></li>\n<li><a href="{base}releases/">Release notes</a></li>\n'
        '<li><a href="https://github.com/gkrost/universal-drive-core">GitHub</a></li>\n</ul>\n</nav>\n</header>\n'
        '<main id="main">\n<h1 id="how-title">{heading}</h1>\n')
FOOT = ('</main>\n<footer><div class="foot-base"><span>Universal Drive · open source</span>'
        '<span class="stamp">Build: <span data-build>development</span></span></div></footer>\n</body>\n</html>\n')
BODY = {
    'index.html': (
        '<h2 id="how">One core.</h2>\n<p>See the <a href="install/">install page</a> and <code>unidrive doctor</code>.</p>\n'
        '<p aria-label="Release status"><a href="releases/#v0.0.5">v0.0.5</a> · <span>01</span></p>\n'
        '<p><a href=".well-known/security.txt">security.txt</a> and <a href="install/unidrive-releases.gpg">the key</a>.</p>\n'
        '<pre><code>curl https://unidrive.krost.org/install/unidrive-releases.gpg | gpg --import &amp;&amp; echo ok</code></pre>\n'
        '<p translate="no">C114 9DEF</p>\n<p>Translate <b>me</b> &amp; <i>us</i>.</p>\n'),
    'install/index.html': (
        '<p>The <a href="../releases/#v0.0.6">release notes</a> list it.</p>\n'
        '<p><a href="unidrive-releases.gpg">release public key</a>.</p>\n<p>Steps: <a>one</a>, <strong>two</strong>.</p>\n'),
}
RICH = 'See the <a>install page</a> and <code>unidrive doctor</code>.'
TAGS = 'changes the tags|do not nest|never closed'
SWITCH = '<li class="lang" translate="no"><details><summary>{}</summary><div class="lang-list">{}</div></details></li></ul>'


def page(name):
    return HEAD.format(path='/' if name == 'index.html' else '/install/', base='' if name == 'index.html' else '../',
                       home='./' if name == 'index.html' else '../', description=f'{name} description',
                       title=f'{name} title', heading=f'{name} heading') + BODY[name] + FOOT


def parse(source):
    """(tokens, tree) of a page, given as text or as its path."""
    parsed = i18n.Page(source if isinstance(source, str) else source.read_text(encoding='utf-8'))
    return parsed, i18n.structure(parsed)


def pieces(source):
    return i18n.pieces(*parse(source))


def texts(source):
    return [piece for piece, _ in pieces(source)]


def links(path):
    parsed = parse(path)[0]
    return [value for k, kind in enumerate(parsed.kind) if kind == 'start' for name, value in parsed.detail[k][1]
            if name in ('href', 'src')]


def site_path(base, link):
    """What a link names on this site, seen from a folder; a folder counts as its index page. None for a fragment,
    another site or a root-relative path."""
    if link.startswith(ORIGIN + '/'):  # a canonical absolute URL of this site
        base, link = '', link[len(ORIGIN):] or '/'
    url = urlsplit(link)
    if not url.path or url.scheme or url.netloc or link.startswith('//'):
        return None
    path = posixpath.normpath(posixpath.join(base, url.path.lstrip('/')))
    return posixpath.normpath(posixpath.join(path, 'index.html')) if url.path.endswith('/') else path


def item(href, lang, name, current=False):
    return f'<a href="{href}" hreflang="{lang}" lang="{lang}"{" aria-current=\"true\"" if current else ""}>{name}</a>'


def without_additions(text):
    """A built page without what the build adds to it: the switcher and the alternate links."""
    return re.sub(r'<link rel="alternate"[^\n]*\n|<li class="lang".*?</li>', '', text)


class Site:
    """The small site in a folder: its pages in source/, its tables in source/i18n/, its build in out/."""

    def __init__(self, folder):
        self.source, self.out = pathlib.Path(folder) / 'site', pathlib.Path(folder) / 'out'
        for name in ('404.html', 'releases/index.html', 'style.css', *TRANSLATED):
            path = self.source / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(page(name) if name in TRANSLATED else '<html lang="en"><body><h1>x</h1></body></html>', encoding='utf-8')

    def catalogue(self):
        found = {}
        for name in sorted(TRANSLATED):
            for piece in texts(self.source / name):
                found.setdefault(piece, name)
        return found

    def table(self, folder, lang, name, name_en, dir=None, change=None, drop=(), raw=None):
        """A table of identity translations, changed where a test says so."""
        strings = {piece: piece for piece in self.catalogue() if piece not in drop}
        strings.update(change or {})
        table = {'lang': lang, 'name': name, 'name_en': name_en, 'strings': strings} | ({'dir': dir} if dir else {})
        (self.source / 'i18n').mkdir(exist_ok=True)
        (self.source / 'i18n' / f'{folder}.json').write_text(raw or json.dumps(table, ensure_ascii=False), encoding='utf-8')

    def build(self):
        shutil.rmtree(self.out, ignore_errors=True)
        shutil.copytree(self.source, self.out, ignore=shutil.ignore_patterns('i18n'))
        i18n.generate(self.source, self.out)

    def read(self, name):
        return (self.out / name).read_text(encoding='utf-8')


class TokensTest(unittest.TestCase):
    def test_tokens_give_the_page_back_byte_for_byte(self):
        pages = [path.read_text(encoding='utf-8') for path in sorted(SITE.rglob('*.html'))]
        pages.append('<!doctype html>\n<!-- c -->\n<p title="a > b">R&D &amp; x\n  y &#39;z&#39;&nbsp;!</p><br/><input disabled>\n'
                     '<script>if (a < b) x()</script>\n<![CDATA[<x>]]>\n<?pi?>\n')
        for text in pages:
            with self.subTest(page=text[:30]):
                parsed = i18n.Page(text)
                self.assertEqual(text, ''.join(parsed.token(k) for k in range(len(parsed.kind))))

    def test_a_tag_closed_by_another_or_never_closed_fails(self):
        for text in ('<p><b>x</p>', '<p>x', '<p>x</b>', 'x</p>'):
            with self.subTest(page=text):
                with self.assertRaises(SystemExit):
                    i18n.structure(i18n.Page(text))


class PiecesTest(unittest.TestCase):
    def test_code_the_brand_and_a_bare_version_number_are_not_pieces(self):
        found = texts(page('index.html'))
        for piece in ('unidrive doctor', 'C114 9DEF', 'v0.0.5', 'uni', 'drive', '01'):
            with self.subTest(text=piece):
                self.assertNotIn(piece, found)
        self.assertFalse(any('curl' in piece for piece in found))

    def test_a_piece_names_its_inline_tags_by_name_and_keeps_the_text(self):
        pieces_ = pieces(page('index.html'))
        kinds = {piece: where[0] for piece, where in pieces_}
        expected = {RICH: 'text', 'Translate <b>me</b> &amp; <i>us</i>.': 'text', 'Build: <span>development</span>': 'text',
                    'index.html title': 'text', 'index.html description': 'attribute', 'Main navigation': 'attribute',
                    'Release status': 'attribute'}
        self.assertEqual(expected, {piece: kinds[piece] for piece in expected})
        # The title element and og:title carry one piece, there as text and here as an attribute.
        self.assertEqual({'attribute', 'text'}, {where[0] for piece, where in pieces_ if piece == 'index.html title'})

    def test_translate_no_is_inherited_and_yes_turns_it_back_on(self):
        self.assertEqual(['free', 'next'],
                         texts('<div translate="no"><p>brand</p><span translate="yes">free</span></div><p>next</p>'))

    def test_translate_no_on_one_element_does_not_reach_its_later_siblings(self):
        self.assertEqual(['next'], texts('<div translate="no"><p>brand</p></div><p>next</p>'))

    def test_a_comment_inside_translated_text_fails(self):
        with self.assertRaisesRegex(SystemExit, 'comment'):
            texts('<p>a <!-- OWNER --> b</p>')


class TableTest(unittest.TestCase):
    def setUp(self):
        self.site = Site(tempfile.TemporaryDirectory().name)
        self.addCleanup(shutil.rmtree, self.site.source.parent, True)

    def failure(self, pattern):
        with self.assertRaises(SystemExit) as caught:
            self.site.build()
        self.assertRegex(str(caught.exception), pattern)
        # A table at fault leaves every page as it was: none was written for.
        self.assertNotIn('class="lang"', self.site.read('index.html'))
        self.assertFalse((self.site.out / 'xx').exists())

    def test_a_missing_translation_fails_and_names_the_page_and_the_piece(self):
        self.site.table('xx', 'xx', 'Tëst', 'Test', drop=(RICH,))
        self.failure(re.escape(f'site/i18n/xx.json: index.html: not translated: "{RICH}"'))

    def test_a_stale_translation_fails(self):
        self.site.table('xx', 'xx', 'Tëst', 'Test', change={'Old text': 'Alt'})
        self.failure(re.escape('site/i18n/xx.json: no page carries "Old text"'))

    def test_a_translation_may_not_drop_add_or_reorder_tags(self):
        piece = 'Translate <b>me</b> &amp; <i>us</i>.'
        for value in ('Traduire <i>me</i> &amp; <b>us</b>.', 'Traduire <b>me</b> &amp; us.', f'Traduire {piece}<b>x</b>',
                      'Traduire <b>me &amp; <i>us</i>.'):
            with self.subTest(value=value):
                self.site.table('xx', 'xx', 'Tëst', 'Test', change={piece: value})
                self.failure(TAGS)

    def test_a_translation_may_not_add_a_tag_to_an_attribute_value(self):
        self.site.table('xx', 'xx', 'Tëst', 'Test', change={'Main navigation': '<b>Main</b>'})
        self.failure(TAGS)

    def test_a_translation_may_not_change_the_code(self):
        self.site.table('xx', 'xx', 'Tëst', 'Test', change={RICH: 'Voir <a>la page</a> et <code>unidrive docteur</code>.'})
        self.failure('the translation changes the code')

    def test_a_blank_translation_fails(self):
        self.site.table('xx', 'xx', 'Tëst', 'Test', change={'One core.': '  '})
        self.failure('the translation is blank')

    def test_a_broken_table_fails_with_its_file_name(self):
        for raw in ('{"lang": ', '{"lang": "xx", "name": "X", "strings": {}}',
                    '{"lang": "xx", "name": "X", "name_en": "X", "dir": "sideways", "strings": {}}'):
            with self.subTest(raw=raw):
                self.site.table('xx', 'xx', 'Tëst', 'Test', raw=raw)
                with self.assertRaisesRegex(SystemExit, re.escape(str(pathlib.Path('i18n') / 'xx.json'))):
                    self.site.build()


class AttributeTest(unittest.TestCase):
    """A translated attribute value is written escaped once: the table's text is escaped as a piece carries it, and
    the attribute must not escape it a second time."""

    def test_a_translated_attribute_with_an_ampersand_or_quotes_is_escaped_once(self):
        site = Site(tempfile.TemporaryDirectory().name)
        self.addCleanup(shutil.rmtree, site.source.parent, True)
        site.table('xx', 'xx', 'Tëst', 'Test', change={
            'Main navigation': 'Navigation & "liens"',
            'index.html description': 'Fichiers &amp; dossiers',
        })
        site.build()
        text = site.read('xx/index.html')
        self.assertIn('aria-label="Navigation &amp; &quot;liens&quot;"', text)
        self.assertIn('<meta name="description" content="Fichiers &amp; dossiers">', text)
        self.assertNotIn('&amp;amp;', text)


class CopyTest(unittest.TestCase):
    def setUp(self):
        self.site = Site(tempfile.TemporaryDirectory().name)
        self.addCleanup(shutil.rmtree, self.site.source.parent, True)
        self.site.table('xx', 'xx-Latn', 'Tëst', 'Test', change={RICH: 'Voir <a>la page</a> et <code>unidrive doctor</code>.'})
        self.site.table('ur', 'ur', 'اردو', 'Urdu', dir='rtl', change={'Main navigation': 'مین نیویگیشن'})
        self.site.build()

    def test_the_english_pages_keep_their_pieces_and_gain_the_switcher_and_the_alternates(self):
        for name in TRANSLATED:
            with self.subTest(page=name):
                place = '' if name == 'index.html' else 'install/'
                text = self.site.read(name)
                self.assertEqual(texts(self.site.source / name), texts(text))
                self.assertIn(f'<link rel="alternate" hreflang="x-default" href="{ORIGIN}/{place}">\n'
                              f'<link rel="alternate" hreflang="en" href="{ORIGIN}/{place}">\n'
                              f'<link rel="alternate" hreflang="xx-Latn" href="{ORIGIN}/xx/{place}">\n'
                              f'<link rel="alternate" hreflang="ur" href="{ORIGIN}/ur/{place}">\n</head>', text)
                # No link of the switcher is empty: an index page is linked as its folder.
                self.assertNotIn('href=""', text)
                hrefs = ('./', 'xx/', 'ur/') if name == 'index.html' else ('./', '../xx/install/', '../ur/install/')
                switch = item(hrefs[0], 'en', 'English', True) + item(hrefs[1], 'xx-Latn', 'Tëst') + item(hrefs[2], 'ur', 'اردو')
                self.assertIn(SWITCH.format('English', switch), text)

    def test_every_piece_of_a_copy_is_one_of_its_translations(self):
        for folder in ('xx', 'ur'):
            table = json.loads((self.site.source / 'i18n' / f'{folder}.json').read_text(encoding='utf-8'))
            values = {tuple(i18n.cut_out(value)) for value in table['strings'].values()}
            for name in TRANSLATED:
                for piece in texts(self.site.out / folder / name):
                    with self.subTest(page=f'{folder}/{name}', piece=piece):
                        self.assertIn(tuple(i18n.cut_out(piece)), values)

    def test_code_the_brand_and_the_fingerprint_are_the_english_page_bytes(self):
        for kept in ('<pre><code>curl https://unidrive.krost.org/install/unidrive-releases.gpg | gpg --import &amp;&amp; echo ok</code></pre>',
                     '<a class="brand" href="./" translate="no">uni<small>drive</small></a>', '<p translate="no">C114 9DEF</p>'):
            with self.subTest(kept=kept):
                self.assertIn(kept, self.site.read('xx/index.html'))

    def test_every_link_of_a_copy_resolves_where_the_english_page_points(self):
        for folder in ('xx', 'ur'):
            for name in TRANSLATED:
                english, moved = links(self.site.source / name), links(self.site.out / folder / name)
                self.assertEqual(len(english) + 7, len(moved))  # four alternates and three switcher links are added
                moved = links(without_additions(self.site.read(f'{folder}/{name}')))
                self.assertEqual(len(english), len(moved))
                for before, after in zip(english, moved):
                    with self.subTest(page=f'{folder}/{name}', link=before):
                        want = site_path(posixpath.dirname(name), before)
                        if want is None:
                            self.assertEqual(before, after)
                            continue
                        if want in TRANSLATED:
                            want = posixpath.join(folder, want)
                        self.assertEqual(want, site_path(posixpath.join(folder, posixpath.dirname(name)), after))

    def test_a_link_that_names_no_path_or_another_site_is_left_alone(self):
        for link in ('#how', 'https://github.com/gkrost/universal-drive-core', 'mailto:oss@unidrive.krost.org', '//cdn.example/x.css', '/style.css'):
            with self.subTest(link=link):
                self.assertEqual(link, i18n.rebase(link, 'install/index.html', 'xx', TRANSLATED))

    def test_a_folder_link_stays_a_folder_link_and_keeps_its_fragment(self):
        self.assertEqual('install/', i18n.rebase('install/', 'index.html', 'xx', TRANSLATED))
        self.assertEqual('./', i18n.rebase('./', 'index.html', 'xx', TRANSLATED))
        self.assertEqual('../', i18n.rebase('../', 'install/index.html', 'xx', TRANSLATED))
        self.assertEqual('../releases/', i18n.rebase('releases/', 'index.html', 'xx', TRANSLATED))
        self.assertEqual('../../install/unidrive-releases.gpg', i18n.rebase('unidrive-releases.gpg', 'install/index.html', 'xx', TRANSLATED))
        self.assertEqual('../../releases/#v0.0.6', i18n.rebase('../releases/#v0.0.6', 'install/index.html', 'xx', TRANSLATED))

    def test_a_copy_names_itself_in_lang_dir_canonical_and_og_url(self):
        self.assertIn('<html lang="xx-Latn">', self.site.read('xx/install/index.html'))
        self.assertIn('<html lang="ur" dir="rtl">', self.site.read('ur/index.html'))
        self.assertIn(f'<meta property="og:url" content="{ORIGIN}/ur/install/">', self.site.read('ur/install/index.html'))
        self.assertIn(f'<link rel="canonical" href="{ORIGIN}/ur/install/">', self.site.read('ur/install/index.html'))

    def test_the_switcher_links_every_language_to_its_copy_of_the_page(self):
        self.assertIn(item('../../install/', 'en', 'English') + item('../../xx/install/', 'xx-Latn', 'Tëst')
                      + item('./', 'ur', 'اردو', True), self.site.read('ur/install/index.html'))
        self.assertIn(item('../', 'en', 'English') + item('./', 'xx-Latn', 'Tëst', True) + item('../ur/', 'ur', 'اردو'),
                      self.site.read('xx/index.html'))
        # and each of them names a page of the build.
        for folder in ('xx', 'ur'):
            for name in TRANSLATED:
                list_ = re.search(r'<div class="lang-list">.*?</div>', self.site.read(f'{folder}/{name}')).group()
                for href in re.findall(r'href="([^"]*)"', list_):
                    with self.subTest(page=f'{folder}/{name}', link=href):
                        self.assertTrue((self.site.out / site_path(posixpath.join(folder, posixpath.dirname(name)), href)).is_file())

    def test_the_pages_that_stay_english_are_left_alone(self):
        for name in ('404.html', 'releases/index.html'):
            self.assertEqual((self.site.source / name).read_text(encoding='utf-8'), self.site.read(name))
        self.assertEqual(set(), {path.relative_to(self.site.out / 'xx').as_posix()
                                 for path in (self.site.out / 'xx').rglob('*.html')} - TRANSLATED)

    def test_the_source_pages_stay_unwritten_and_the_tables_unpublished(self):
        self.assertNotIn('class="lang"', (self.site.source / 'index.html').read_text(encoding='utf-8'))
        self.assertFalse((self.site.out / 'i18n').exists())


class NoTableTest(unittest.TestCase):
    def test_without_a_table_the_pages_are_left_as_they_are(self):
        site = Site(tempfile.TemporaryDirectory().name)
        self.addCleanup(shutil.rmtree, site.source.parent, True)
        (site.source / 'i18n').mkdir()
        site.build()
        for path in site.source.rglob('*'):
            if path.is_file():
                self.assertEqual(path.read_bytes(), (site.out / path.relative_to(site.source)).read_bytes())


class RealSiteTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.languages = i18n.load(SITE / 'i18n')
        cls.release = release.load(SITE)

    def built(self, directory):
        """The real site as build.py makes it: copied, rendered from release.json, translated."""
        target = pathlib.Path(directory) / 'site-build'
        shutil.copytree(SITE, target, ignore=shutil.ignore_patterns('i18n', 'release.json'))
        release.render_tree(target, self.release)
        i18n.generate(SITE, target)
        return target

    def test_every_language_table_carries_exactly_the_english_pieces(self):
        catalogue = {}
        for path in sorted(SITE.rglob('*.html')):
            if path.relative_to(SITE).as_posix() not in i18n.ENGLISH_ONLY:
                for piece in texts(release.render(path.read_text(encoding='utf-8'), self.release, str(path))):
                    catalogue.setdefault(piece, path.relative_to(SITE).as_posix())
        for folder, language in self.languages:
            with self.subTest(language=folder):
                language = release.for_table(language, self.release, catalogue)
                _, problems = i18n.checked(f'site/i18n/{folder}.json', language, catalogue)
                self.assertEqual([], problems, '\n'.join(problems))

    def test_the_ten_languages_are_there_once_each(self):
        self.assertEqual({'bn', 'hi', 'id', 'ja', 'ko', 'ta', 'th', 'ur', 'vi', 'zh'}, {folder for folder, _ in self.languages})
        self.assertEqual(10, len({language['lang'] for _, language in self.languages}))
        self.assertEqual(['ur'], [folder for folder, language in self.languages if language['dir'] == 'rtl'])

    def test_the_real_site_builds_and_passes_check(self):
        with tempfile.TemporaryDirectory() as directory:
            target = self.built(directory)
            stdout = io.StringIO()
            with contextlib.redirect_stdout(stdout), patch.object(sys, 'argv', [str(CHECK), str(target)]):
                runpy.run_path(str(CHECK), run_name='__main__')
            self.assertIn(f'Checked {5 + 3 * len(self.languages)} pages', stdout.getvalue())
            self.assertFalse((target / 'i18n').exists())

    def test_every_built_page_names_the_product_universal_drive(self):
        # gkrost/unidrive-cli#1481: the product is Universal Drive on every page and in every language, and browser
        # translation leaves the brand alone. Only the release notes' past entries keep the old name.
        with tempfile.TemporaryDirectory() as directory:
            target = self.built(directory)
            for page in sorted(target.rglob('*.html')):
                rel = page.relative_to(target).as_posix()
                with self.subTest(page=rel):
                    text = page.read_text(encoding='utf-8')
                    self.assertIn('Universal Drive <small>engine</small>', text)
                    for brand in re.findall(r'<a class="brand"[^>]*>', text):
                        self.assertIn('translate="no"', brand)
                    self.assertNotIn(OLD_NAME, outside_history(text))
        for folder, language in self.languages:
            with self.subTest(language=folder):
                self.assertNotIn(OLD_NAME, json.dumps(language, ensure_ascii=False))

    def test_only_the_release_history_may_keep_the_old_name(self):
        page = ('<head><title>Releases - Universal Drive engine</title></head>'
                f'<article class="release" id="v0.0.6"><p>{OLD_NAME} for Windows</p></article>'
                f'<section class="prose" id="measurements"><h3>{OLD_NAME} and Internxt</h3></section>'
                '<footer class="site-foot">Universal Drive</footer>')
        self.assertNotIn(OLD_NAME, outside_history(page))
        self.assertIn(OLD_NAME, outside_history(page.replace('<footer class="site-foot">Universal', f'<footer class="site-foot">{OLD_NAME} Universal')))
        self.assertIn(OLD_NAME, outside_history(page.replace('<title>Releases', f'<title>{OLD_NAME} Releases')))


if __name__ == '__main__':
    unittest.main()
