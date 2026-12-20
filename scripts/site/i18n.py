"""The translated pages. build.py derives site-build/<lang>/ from the English pages and site/i18n/<lang>.json.

A page is translated piece by piece. A piece is the text an element carries, with the inline tags inside it named by
their tag ("The <a>release notes</a> cover ..."), or the value of alt, aria-label, title, the description and the Open
Graph title and description. Code, the brand and anything marked translate="no" stay as it is, and so does a version
number alone (v0.0.5). A table's "strings" map the English piece to its translation and must carry exactly the pieces
of the English pages: one that is missing, stale, blank, or that changes a tag or the code fails the build, so no page
goes out half translated or with a link of its own. `python3 scripts/site/i18n.py` prints the pieces.

The copy of a page under <lang>/ keeps its links working: a target that is translated is linked in the copy's own
language, everything else (the stylesheet, the key, the pages that stay English) keeps its English target. Its lang
and dir attributes, canonical URL, og:url and hreflang alternates name the copy, and every translated page, the
English ones included, ends its navigation with the language switcher.

404.html and the release notes stay English: Pages serves the one 404 at every missing path, whatever the language,
and the notes are rewritten for every release.
"""
import html
import json
import pathlib
import posixpath
import re
from html.parser import HTMLParser
from urllib.parse import urlsplit

import release

ORIGIN = 'https://unidrive.krost.org'  # the origin check.py knows
ENGLISH_ONLY = {'404.html', 'releases/index.html'}
ENGLISH = {'lang': 'en', 'name': 'English'}
VOID = {'area', 'base', 'br', 'col', 'embed', 'hr', 'img', 'input', 'link', 'meta', 'param', 'source', 'track', 'wbr'}
NOT_PROSE = {'code', 'kbd', 'pre', 'samp', 'script', 'style', 'var'}
ATTRIBUTES = ('alt', 'aria-label', 'title')
DESCRIPTIONS = {'description', 'og:description', 'og:title'}
SPACE = re.compile(r'[ \t\r\n\f]+')
LETTER = re.compile(r'[^\W\d_]')
VERSION = re.compile(r'v?\d+(?:\.\d+)+')
TAG = re.compile('<[^>]*>')


def shown(text):
    return json.dumps(text, ensure_ascii=False)


def text(raw):
    """Text as a piece carries it: entities decoded, ASCII whitespace collapsed to one space, escaped again."""
    return html.escape(SPACE.sub(' ', html.unescape(raw)), quote=False)


class Page(HTMLParser):
    """A page as tokens: token(k) is text[starts[k]:starts[k + 1]], exactly as written."""

    def __init__(self, page):
        super().__init__(convert_charrefs=False)
        self.text = page
        self.starts, self.kind, self.detail = [], [], []
        lines = [0] + [match.end() for match in re.finditer('\n', page)]
        self.where = lambda: lines[self.getpos()[0] - 1] + self.getpos()[1]
        self.feed(page)
        self.close()
        self.starts.append(len(page))

    def token(self, k):
        return self.text[self.starts[k]:self.starts[k + 1]]

    def add(self, kind, detail=None):
        self.starts.append(self.where())
        self.kind.append(kind)
        self.detail.append(detail)

    def handle_starttag(self, tag, attrs):
        self.add('start', (tag, attrs, False))

    def handle_startendtag(self, tag, attrs):
        self.add('start', (tag, attrs, True))

    def handle_endtag(self, tag):
        self.add('end', tag)

    def handle_data(self, data):
        self.add('text')

    def handle_other(self, data):
        self.add('other')

    handle_entityref = handle_charref = handle_data
    handle_comment = handle_decl = handle_pi = unknown_decl = handle_other

    def start_tag(self, k, attrs):
        """The k-th token, a start tag, with these attributes."""
        tag, _, empty = self.detail[k]
        parts = [f' {name}' if value is None else f' {name}="{html.escape(value, quote=True)}"' for name, value in attrs]
        return f'<{tag}{"".join(parts)}{" />" if empty else ">"}'

    def inner(self, node):
        """The tags inside a node, in document order: (token of the start tag, token of the end tag; None for an
        empty element)."""
        found = []
        for child in node.children:
            if child.tag is None or child.tag == '':
                continue
            found.append((child.token, None if child.close == child.token else child.close))
            found += self.inner(child)
        return found


class Node:
    """An element (tag, the token of its start tag, the token of its end tag), a run of text (tag None), or a comment
    or the doctype (tag '')."""

    def __init__(self, tag=None, attrs=(), token=0):
        self.tag, self.attrs, self.token = tag, dict(attrs), token
        self.close = token  # an element's last token; past a run of text
        self.children = []

    def raw(self, page):
        return page.text[page.starts[self.token]:page.starts[self.close]]


def structure(page):
    """The page as a tree. check.py wants the tags balanced, so a stray one fails here too."""
    root = Node()
    open_ = [root]
    for k, kind in enumerate(page.kind):
        if kind == 'start':
            tag, attrs, empty = page.detail[k]
            node = Node(tag, attrs, k)
            open_[-1].children.append(node)
            if empty or tag in VOID:
                node.close = k
            else:
                open_.append(node)
        elif kind == 'end':
            if open_[-1].tag != page.detail[k]:
                raise SystemExit(f'<{open_[-1].tag}> is closed by </{page.detail[k]}>')
            open_.pop().close = k
        else:
            last = open_[-1].children[-1] if open_[-1].children else None
            if kind == 'text' and last is not None and last.tag is None:
                last.close = k + 1
            else:
                node = Node(None if kind == 'text' else '', token=k)
                node.close = k + 1
                open_[-1].children.append(node)
    if len(open_) > 1:
        raise SystemExit(f'<{open_[-1].tag}> is never closed')
    return root


def first(root, tag):
    """The first element with this tag, in document order."""
    for child in root.children:
        if child.tag == tag:
            return child
        if child.tag is not None and child.tag != '':
            found = first(child, tag)
            if found:
                return found


def content(page, node):
    """What the page puts between an element's tags, as a piece names it."""
    parts = []
    for child in node.children:
        if child.tag is None:
            parts.append(text(child.raw(page)))
        elif child.tag == '':
            raise SystemExit('a comment inside text that is translated')
        elif child.close == child.token:
            parts.append(f'<{child.tag}/>')
        else:
            parts.append(f'<{child.tag}>{content(page, child)}</{child.tag}>')
    if parts and node.children[0].tag is None:
        parts[0] = parts[0].lstrip(' ')
    if parts and node.children[-1].tag is None:
        parts[-1] = parts[-1].rstrip(' ')
    return ''.join(parts)


def pieces(page, root):
    """(the English piece, where it sits) for every piece of a page, in document order: ('text', node) or
    ('attribute', token, name)."""
    def visit(node, translate):
        for child in node.children:
            if child.tag is None or child.tag == '' or child.tag in NOT_PROSE:
                continue
            yes = translate
            if 'translate' in child.attrs:
                yes = child.attrs['translate'].strip().lower() != 'no'
            if yes:
                for name in ATTRIBUTES:
                    if name in child.attrs and LETTER.search(child.attrs[name]):
                        yield SPACE.sub(' ', child.attrs[name]).strip(' '), ('attribute', child.token, name)
                if child.tag == 'meta' and (child.attrs.get('name') or child.attrs.get('property')) in DESCRIPTIONS:
                    yield SPACE.sub(' ', child.attrs['content']).strip(' '), ('attribute', child.token, 'content')
            if not any(inner.tag is None and LETTER.search(inner.raw(page)) for inner in child.children):
                yield from visit(child, yes)  # no text of its own: its children may have
            elif yes:
                plain = html.unescape(TAG.sub('', content(page, child))).strip()
                if LETTER.search(plain) and not VERSION.fullmatch(plain):
                    yield content(page, child), ('text', child)
    return list(visit(root, True))


def cut_out(piece):
    """A piece cut into its runs of text (str) and its tags (('<', tag) and ('</', tag)); the tags must nest."""
    page = Page(piece)
    runs, stack, raw = [], [], []
    for k, kind in enumerate(page.kind):
        if kind == 'text':
            raw.append(page.token(k))
            continue
        if raw:
            runs.append(text(''.join(raw)))
            raw = []
        if kind == 'start':
            tag, _, empty = page.detail[k]
            runs.append(('<', tag))
            if not empty:
                stack.append(tag)
        elif kind == 'end':
            if not stack or stack[-1] != page.detail[k]:
                raise ValueError(f'the tags do not nest: </{page.detail[k]}>')
            stack.pop()
            runs.append(('</', page.detail[k]))
        else:
            raise ValueError('a comment is not text')
    if raw:
        runs.append(text(''.join(raw)))
    if stack:
        raise ValueError(f'<{stack[-1]}> is never closed')
    if runs and isinstance(runs[0], str):
        runs[0] = runs[0].lstrip(' ')
    if runs and isinstance(runs[-1], str):
        runs[-1] = runs[-1].rstrip(' ')
    return runs


def fixed(runs):
    """The text that is not the translation's to change: what sits inside code, kbd, samp and var."""
    kept, inside = [], False
    for run in runs:
        if isinstance(run, str):
            if inside:
                kept.append(run)
        elif run[1] in NOT_PROSE:
            inside = run[0] == '<'
    return ''.join(kept)


def checked(path, language, catalogue):
    """The language's pieces, each cut into text and tags, and what is wrong with its table."""
    strings = language['strings']
    problems = [f'{path}: no page carries {shown(piece)}' for piece in strings if piece not in catalogue]
    cut = {}
    for piece, page in catalogue.items():
        if piece not in strings:
            problems.append(f'{path}: {page}: not translated: {shown(piece)}')
            continue
        try:
            runs = cut_out(strings[piece])
            tags = [run for run in runs if not isinstance(run, str)]
            if tags != [run for run in cut_out(piece) if not isinstance(run, str)]:
                raise ValueError('the translation changes the tags')
            if fixed(runs) != fixed(cut_out(piece)):
                raise ValueError('the translation changes the code')
            if not ''.join(run for run in runs if isinstance(run, str)).strip():
                raise ValueError('the translation is blank')
        except ValueError as error:
            problems.append(f'{path}: {page}: {error}: {shown(piece)} -> {shown(strings[piece])}')
            continue
        cut[piece] = runs
    return cut, problems


def load(tables):
    """[(folder, language)] by the language's English name. The folder is the table's file name and the folder of
    its pages."""
    found = []
    for path in sorted(tables.glob('*.json')):
        try:
            table = json.loads(path.read_text(encoding='utf-8'))
            language = {key: table[key] for key in ('lang', 'name', 'name_en', 'strings')} | {'dir': table.get('dir', 'ltr')}
            language |= {key: table[key] for key in ('date_format', 'months', 'digits') if key in table}
            if language['dir'] not in ('ltr', 'rtl'):
                raise ValueError('dir is ltr or rtl')
            if 'date_format' in language and not all(f'{{{name}}}' in language['date_format'] for name in ('day', 'month', 'year')):
                raise ValueError('date_format names {day}, {month} and {year}')
            if 'months' in language and not (isinstance(language['months'], list) and len(language['months']) == 12 and all(language['months'])):
                raise ValueError('months are twelve names')
            if 'digits' in language and not (isinstance(language['digits'], str) and len(language['digits']) == 10):
                raise ValueError('digits are ten numerals, 0 to 9')
            found.append((path.stem, language))
        except (json.JSONDecodeError, KeyError, ValueError) as error:
            raise SystemExit(f'{path}: {error}')
    return sorted(found, key=lambda item: item[1]['name_en'])


def location(page):
    """A page's path on the origin: '' for the home page, 'install/' for a folder's index page, else the file."""
    folder, name = posixpath.split(page)
    return (folder + '/' if folder else '') + ('' if name == 'index.html' else name)


def rebase(link, page, folder, pages):
    """A link as the copy of page under folder/ carries it: to a translated page in its own language, to everything
    else where the English page points."""
    url = urlsplit(link)
    if not url.path or url.scheme or url.netloc or link.startswith('//') or url.path.startswith('/'):
        return link
    target = posixpath.normpath(posixpath.join(posixpath.dirname(page), url.path))
    directory = url.path.endswith('/')
    if posixpath.normpath(posixpath.join(target, 'index.html')) in pages:
        target = posixpath.normpath(posixpath.join(target, 'index.html'))
    if target in pages:
        target = posixpath.join(folder, target)
    new = posixpath.relpath(target, posixpath.join(folder, posixpath.dirname(page)))
    if directory:
        new = new[:-len('index.html')] if new.endswith('index.html') else new + '/'
    return (new or './') + (f'?{url.query}' if url.query else '') + (f'#{url.fragment}' if url.fragment else '')


def counterpart(page, target, here):
    """The link from the copy of page under here/ (None is the English page) to its copy under target/."""
    new = posixpath.relpath(posixpath.join(target, page) if target else page,
                            posixpath.dirname(posixpath.join(here, page) if here else page))
    # An index page is linked as its folder, the way the English pages link theirs.
    return (posixpath.dirname(new) or '.') + '/' if posixpath.basename(page) == 'index.html' else new


def alternates(page, languages):
    english = f'{ORIGIN}/{location(page)}'
    links = [f'<link rel="alternate" hreflang="x-default" href="{english}">', f'<link rel="alternate" hreflang="en" href="{english}">']
    links += [f'<link rel="alternate" hreflang="{language["lang"]}" href="{ORIGIN}/{folder}/{location(page)}">' for folder, language in languages]
    return '\n'.join(links) + '\n'


def switcher(page, here, languages):
    """The last item of the navigation: the page's language, and every language's copy of the page. Each name is its
    language's own, so nothing may translate it, here or in a browser."""
    items = []
    for folder, language in [(None, ENGLISH)] + languages:
        current = ' aria-current="true"' if folder == here else ''
        items.append(f'<a href="{counterpart(page, folder, here)}" hreflang="{language["lang"]}" lang="{language["lang"]}"{current}>'
                     f'{html.escape(language["name"])}</a>')
    name = dict(languages)[here]['name'] if here else ENGLISH['name']
    return (f'<li class="lang" translate="no"><details><summary>{html.escape(name)}</summary>'
            f'<div class="lang-list">{"".join(items)}</div></details></li>')


def rebuild(page, root, rel, pages, languages, folder=None, language=None, cut=None):
    """The page as it is written out: the English page with the switcher, or its copy under folder/."""
    out = [page.token(k) for k in range(len(page.kind))]
    changed = {}

    def put(k, name, value):
        attrs = changed.setdefault(k, list(page.detail[k][1]))
        names = [other for other, _ in attrs]
        if name in names:
            attrs[names.index(name)] = (name, value)
        else:
            attrs.append((name, value))
        out[k] = page.start_tag(k, attrs)

    if folder:
        document = first(root, 'html')
        if document:
            put(document.token, 'lang', language['lang'])
            if language['dir'] != 'ltr':
                put(document.token, 'dir', language['dir'])
        for piece, where in pieces(page, root):
            if where[0] == 'attribute':
                # The runs are text as a piece carries it, escaped; start_tag escapes the value itself.
                put(where[1], where[2], html.unescape(''.join(cut[piece])))
        # The links first: the text below takes its tags from what they are by then.
        for k, kind in enumerate(page.kind):
            if kind != 'start':
                continue
            attrs = dict(page.detail[k][1])
            for name in ('href', 'src'):
                if name in attrs:
                    put(k, name, rebase(attrs[name], rel, folder, pages))
            if attrs.get('property') == 'og:url':
                put(k, 'content', f'{ORIGIN}/{folder}/{location(rel)}')
            elif 'canonical' in attrs.get('rel', '').split():
                put(k, 'href', f'{ORIGIN}/{folder}/{location(rel)}')
        for piece, where in pieces(page, root):
            if where[0] == 'attribute':
                continue
            node = where[1]
            written, closing, seen, inner = [], [], 0, page.inner(node)
            for run in cut[piece]:
                if isinstance(run, str):
                    written.append(run)
                elif run[0] == '<':
                    written.append(out[inner[seen][0]])
                    if inner[seen][1] is not None:
                        closing.append(inner[seen][1])
                    seen += 1
                else:
                    written.append(out[closing.pop()])
            out[node.token + 1] = ''.join(written)
            for k in range(node.token + 2, node.close):
                out[k] = ''
    head, nav = first(root, 'head'), first(root, 'nav')
    if head:
        out[head.close] = alternates(rel, languages) + out[head.close]
    if nav:
        list_ = [child for child in nav.children if child.tag is not None and child.tag != ''][-1]
        out[list_.close] = switcher(rel, folder, languages) + out[list_.close]
    return ''.join(out)


def generate(source, target):
    """Writes the language folders into the built site, and the switcher into every translated page."""
    if not (source / 'i18n').is_dir():
        return
    languages = load(source / 'i18n')
    if not languages:
        return  # nothing to switch to
    parsed = []
    for path in sorted(target.rglob('*.html')):
        rel = path.relative_to(target).as_posix()
        if rel not in ENGLISH_ONLY:
            page = Page(path.read_text(encoding='utf-8'))
            parsed.append((rel, page, structure(page)))
    catalogue = {}
    for rel, page, root in parsed:
        for piece, _ in pieces(page, root):
            catalogue.setdefault(piece, rel)
    cut, problems = {}, []
    data = release.load(source)
    if data:
        # The tables hold {{version}} and a date format, not the release's own words.
        languages = [(folder, release.for_table(language, data, catalogue)) for folder, language in languages]
    for folder, language in languages:
        cut[folder], found = checked(f'site/i18n/{folder}.json', language, catalogue)
        problems += found
    if problems:
        raise SystemExit('\n'.join(problems))
    pages = {rel for rel, _, _ in parsed}
    for rel, page, root in parsed:
        (target / rel).write_text(rebuild(page, root, rel, pages, languages), encoding='utf-8')
        for folder, language in languages:
            path = target / folder / rel
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(rebuild(page, root, rel, pages, languages, folder, language, cut[folder]), encoding='utf-8')


if __name__ == '__main__':
    catalogue = {}
    for path in sorted(pathlib.Path('site').rglob('*.html')):
        rel = path.relative_to('site').as_posix()
        if rel not in ENGLISH_ONLY:
            data = release.load('site')
            raw = path.read_text(encoding='utf-8')
            page = Page(release.render(raw, data, str(path)) if data else raw)
            for piece, _ in pieces(page, structure(page)):
                catalogue.setdefault(piece, rel)
    for piece, rel in catalogue.items():
        print(f'{rel}\t{piece}')
