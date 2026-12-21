"""site/release.json names the latest release once; the pages and the translation tables take it from there.

A release is one edit of site/release.json plus the release-notes text of the new entry in site/releases/index.html.
The pages hold placeholders where they name the release, and build.py renders them into the built site:

  {{version}}   0.0.9              {{previous}}  0.0.8, the release before it
  {{vid}}       009 (anchors)      {{upcoming}}  the next version; an error while the file says "upcoming": null
  {{date}}      18 December 2026   {{assets}}    the asset names as <li> items     {{bom}}  the component inventory's name

The translation tables hold no day and no version: a piece with {{version}} is expanded in its key and its value, and
the date piece takes the table's date_format ("{day} {month} {year}"), with "months" (twelve names; without them the
month is its number) and "digits" (ten numerals, when the language writes its own).

problems() is what build.py and check.py run over the rendered pages: a hand-written page that names another latest
version, or another date, fails, and so does the README's "the latest is" line (readme_problems).
"""
import datetime
import json
import pathlib
import re

ENGLISH_MONTHS = ['January', 'February', 'March', 'April', 'May', 'June', 'July', 'August', 'September', 'October',
                  'November', 'December']
VERSION = re.compile(r'\d+\.\d+\.\d+')
PLACEHOLDER = re.compile(r'\{\{\s*([a-z_]+)\s*\}\}')
FIELDS = {'version', 'date', 'previous', 'upcoming', 'assets'}


def as_tuple(version):
    return tuple(int(part) for part in version.split('.'))


def load(site):
    """The release data of a site folder (a dict), or None when the folder has no release.json."""
    path = pathlib.Path(site) / 'release.json'
    if not path.is_file():
        return None
    try:
        data = json.loads(path.read_text(encoding='utf-8'))
    except json.JSONDecodeError as error:
        raise SystemExit(f'{path}: {error}')
    problems = []
    if not isinstance(data, dict) or set(data) != FIELDS:
        problems.append(f'the fields are exactly {sorted(FIELDS)}')
    else:
        for key in ('version', 'previous'):
            if not isinstance(data[key], str) or not VERSION.fullmatch(data[key]):
                problems.append(f'{key} is a version like 0.0.9')
        if data['upcoming'] is not None and not (isinstance(data['upcoming'], str) and VERSION.fullmatch(data['upcoming'])):
            problems.append('upcoming is a version, or null')
        try:
            datetime.date.fromisoformat(data['date'])
        except (TypeError, ValueError):
            problems.append('date is a day like 2026-12-18')
        if not isinstance(data['assets'], list) or not data['assets'] or not all(isinstance(a, str) for a in data['assets']):
            problems.append('assets is a list of asset names ({version} stands for the version)')
        elif sum(a.endswith('.bom.json') for a in data['assets']) > 1:
            problems.append('at most one asset is the .bom.json')
        if not problems:
            jar = f"unidrive-{data['version']}.jar"
            expected = {jar + suffix for suffix in ('', '.asc', '.sha256', '.sha256.asc')}
            names = assets(data)
            if not expected.issubset(names) or len(names) != len(set(names)):
                problems.append(f'assets must contain the jar and its matching checksum and signatures for {jar}')
            if as_tuple(data['previous']) >= as_tuple(data['version']):
                problems.append('previous is older than version')
            if data['upcoming'] and as_tuple(data['upcoming']) <= as_tuple(data['version']):
                problems.append('upcoming is newer than version')
    if problems:
        raise SystemExit(f'{path}: ' + '; '.join(problems))
    return data


def english_date(release):
    d = datetime.date.fromisoformat(release['date'])
    return f'{d.day} {ENGLISH_MONTHS[d.month - 1]} {d.year}'


def assets(release):
    return [name.replace('{version}', release['version']) for name in release['assets']]


def values(release):
    """The placeholders of a page; None for one the file cannot fill."""
    names = assets(release)
    bom = [name for name in names if name.endswith('.bom.json')]
    return {
        'version': release['version'],
        'vid': release['version'].replace('.', ''),
        'previous': release['previous'],
        'date': english_date(release),
        'upcoming': release['upcoming'],
        'assets': ''.join(f'<li>{name}</li>' for name in names),
        'bom': bom[0] if bom else None,
    }


def render(text, release, where='text'):
    """The text with every placeholder filled in; an unknown one, or one the file has no value for, is an error."""
    known = values(release)

    def fill(match):
        key = match.group(1)
        if known.get(key) is None:
            raise SystemExit(f'{where}: {{{{{key}}}}} has no value in site/release.json')
        return known[key]
    return PLACEHOLDER.sub(fill, text)


def render_tree(root, release):
    """Renders every page under root in place."""
    for page in sorted(pathlib.Path(root).rglob('*.html')):
        page.write_text(render(page.read_text(encoding='utf-8'), release, str(page)), encoding='utf-8')


def translated_date(release, table):
    """The date as the table's language writes it, or None when the table gives no date_format."""
    pattern = table.get('date_format')
    if not pattern:
        return None
    d = datetime.date.fromisoformat(release['date'])
    months = table.get('months')
    numerals = table.get('digits')

    def numbers(text):
        return text if not numerals else ''.join(numerals[int(c)] if c.isdigit() else c for c in text)
    month = months[d.month - 1] if months else numbers(str(d.month))
    return pattern.replace('{day}', numbers(str(d.day))).replace('{year}', numbers(str(d.year))).replace('{month}', month)


def for_table(language, release, catalogue):
    """The language's table for this release: {{version}} and the like expanded in every key and value, and the date
    piece written in the table's own date format when a page carries the English date."""
    known = {key: value for key, value in values(release).items() if value is not None}

    def expand(text):
        return PLACEHOLDER.sub(lambda m: known.get(m.group(1), m.group(0)), text)
    strings = {expand(key): expand(value) for key, value in language['strings'].items()}
    shown = translated_date(release, language)
    if shown is not None and english_date(release) in catalogue:
        strings[english_date(release)] = shown
    return language | {'strings': strings}


def problems(root, release):
    """What the rendered English pages under root say that release.json does not."""
    root = pathlib.Path(root)
    v, d, nxt = release['version'], english_date(release), release['upcoming']
    bom = values(release)['bom']
    found = []

    def page(rel):
        path = root / rel
        if not path.is_file():
            found.append(f'{rel}: missing (it names the latest release)')
            return None
        return path.read_text(encoding='utf-8')

    def want(rel, text, needle, what):
        if text is not None and needle not in text:
            found.append(f'{rel}: {what}: expected {needle!r} (site/release.json says v{v}, {d})')

    notes = page('releases/index.html')
    if notes is not None:
        entries = re.findall(r'<article class="release([^"]*)" id="v([0-9.]+)"(.*?)</article>', notes, re.S)
        latest = [version for _, version, body in entries if '<span class="badge ok">Released · latest</span>' in body]
        upcoming = [version for classes, version, _ in entries if 'upcoming' in classes.split()]
        if latest != [v]:
            found.append(f'releases/index.html: entries marked latest are {latest}, site/release.json says [{v!r}]')
        if upcoming != ([nxt] if nxt else []):
            found.append(f'releases/index.html: upcoming entries are {upcoming}, site/release.json says {nxt!r}')
        want('releases/index.html', notes, f'The latest signed download is v{v}, published on {d}', 'lead')
        want('releases/index.html', notes, f'Install and verify v{v}</a>', 'lead link')
        want('releases/index.html', notes, f'<a href="#v{v}">v{v} · latest</a>', 'contents')
        body = next((body for _, version, body in entries if version == v), None)
        if body is not None:
            want('releases/index.html', body, f'<dt>Date</dt><dd>{d}</dd>', f'v{v} entry')
            block = re.search(r'<ul class="assets">(.*?)</ul>', body, re.S)
            listed = re.findall(r'<li>([^<]+)</li>', block.group(1)) if block else []
            if listed != assets(release):
                found.append(f'releases/index.html: v{v} lists the assets {listed}, site/release.json says {assets(release)}')
        if nxt:
            want('releases/index.html', notes, f'<a href="#v{nxt}">v{nxt} · upcoming</a>', 'contents')
            want('releases/index.html', notes, f'compare/v{v}...main', 'compare link')

    home = page('index.html')
    want('index.html', home, f'<span class="what">Latest signed</span><a href="releases/#v{v}">v{v}</a>', 'release strip')
    if home is not None:
        strip = re.search(r'Latest signed</span>.*?</li>', home, re.S)
        if strip and f'<span class="stamp">{d}</span>' not in strip.group(0):
            found.append(f'index.html: the release strip does not carry the date {d}')
        shown = re.findall(r'<span class="what">Next</span><a href="releases/#v([0-9.]+)">v[0-9.]+</a>', home)
        if shown != ([nxt] if nxt else []):
            found.append(f'index.html: the "Next" strip names {shown}, site/release.json says {nxt!r}')

    install = page('install/index.html')
    if install is not None:
        if re.findall(r'(?:^|<code>)ver=([0-9.]+)$', install, re.M) != [v]:
            found.append(f'install/index.html: the ver= lines are not exactly [{v!r}]')
        tagged = sorted(set(re.findall(r'releases/tag/v([0-9.]+)', install)))
        if tagged != [v]:
            found.append(f'install/index.html: release links name {tagged}, not only v{v}')
        want('install/index.html', install, f'Signed Java jar (v{v})', 'heading')
        if bom:
            want('install/index.html', install, bom, 'component inventory')

    want('android.html', page('android.html'), f'the latest is v{v}', 'release status')
    return found


def readme_problems(readme, release):
    """The README's "the latest is vX" line names the file's version."""
    named = re.findall(r'the latest is v([0-9.]+)', pathlib.Path(readme).read_text(encoding='utf-8'))
    if named != [release['version']]:
        return [f'{readme}: "the latest is v..." names {named}, site/release.json says v{release["version"]}']
    return []
