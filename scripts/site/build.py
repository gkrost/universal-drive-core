import datetime, pathlib, re, shutil, subprocess, sys

sys.path.insert(0, str(pathlib.Path(__file__).parent))  # the sibling i18n module, also when runpy runs this file
import i18n
import release

source = pathlib.Path('site').resolve()
target = pathlib.Path(sys.argv[1] if len(sys.argv) > 1 else 'site-build').resolve()
if target.is_relative_to(source):
    raise SystemExit('Choose an output directory outside the site source')
if target.exists():
    raise SystemExit(f'{target} already exists; choose a new output directory')
revision = subprocess.check_output(['git', 'rev-parse', '--short=12', 'HEAD'], text=True).strip()
built = datetime.datetime.now(datetime.timezone.utc).strftime('%Y-%m-%d %H:%M UTC')
shutil.copytree(source, target, ignore=shutil.ignore_patterns('i18n', 'release.json'))
data = release.load(source)
if data:
    try:
        release.render_tree(target, data)
        found = release.problems(target, data)
        if pathlib.Path('README.md').is_file():
            found += release.readme_problems('README.md', data)
        if found:
            raise SystemExit('The pages and site/release.json disagree:\n' + '\n'.join(found))
    except SystemExit:
        shutil.rmtree(target)
        raise
i18n.generate(source, target)
for page in target.rglob('*.html'):
    content = page.read_text(encoding='utf-8')
    page.write_text(re.sub(r'(?<=<span data-build>)[^<]*(?=</span>)', f'{revision} · built {built}', content), encoding='utf-8')
