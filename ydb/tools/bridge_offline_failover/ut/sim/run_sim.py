# Run the bash blocks of README.md verbatim against fake ssh/scp/systemctl/ydbd on synthetic disks (manual check:
# python3 ut/sim/run_sim.py; needs bash and python3 in PATH). The rollback must end with MISMATCH.
import json, os, re, shutil, subprocess, sys, tempfile, textwrap
here = os.path.dirname(os.path.abspath(__file__))
root = os.path.abspath(os.path.join(here, '..', '..'))
tmp = tempfile.mkdtemp(prefix='bridge-offline-failover-sim-')
work = os.path.join(tmp, 'work')
store = os.path.join(tmp, 'store')
os.makedirs(os.path.join(work, 'meta'))
# the fake commands are kept as bin/<name>.sh (the repository ignores files without an extension)
fake_bin = os.path.join(tmp, 'bin')
os.makedirs(fake_bin)
for name in os.listdir(os.path.join(here, 'bin')):
    if name.endswith('.sh'):
        dst = os.path.join(fake_bin, name[:-3])
        shutil.copy(os.path.join(here, 'bin', name), dst)
        os.chmod(dst, 0o755)
subprocess.check_call([sys.executable, os.path.join(here, 'populate.py'), store])
blocks = [textwrap.dedent(b) for b in re.findall(r'```bash\n(.*?)```', open(os.path.join(root, 'README.md')).read(), re.S)]
def find(marker):
    found = [b for b in blocks if marker in b]
    assert len(found) == 1, marker
    return found[0]
env = dict(os.environ, PATH=fake_bin + ':' + os.environ['PATH'], YDBD='fake-ydbd',
           SCRIPT=os.path.join(root, 'bridge_offline_failover.py'), SIM_STORE=store)
def sh(script, title, cwd=work, host=None):
    print('=== ' + title)
    e = dict(env, FAKE_HOST=host) if host else env
    p = subprocess.run(['bash', '-c', 'set -o pipefail\n' + script], cwd=cwd, env=e, stdout=subprocess.PIPE,
                       stderr=subprocess.STDOUT, universal_newlines=True)
    print(p.stdout.rstrip())
    print('exit', p.returncode)
    return p.returncode, p.stdout
def subst(block, **kw):
    for k, v in kw.items():
        block = block.replace('<%s>' % k, v)
    return block
def check(ok, what):
    if not ok:
        print('SIMULATION FAILED: ' + what)
        sys.exit(1)
def last_line(text):
    lines = text.strip().splitlines()
    return lines[-1] if lines else ''

# scenario A, from the admin machine
first = find('--tsv > drives.tsv').replace('<host>', 'host-pile1-0.example').replace('nvme_01', 'ydb_disk_1').replace(' [--pile pileN ...]', '')
rc, _ = sh(first, 'step 2A.1: first read + plan')
check(rc == 0, 'first read + plan')
rc, _ = sh(find(': > index.tsv'), 'step 2A.2: collect')
check(rc == 0, 'collect')
rc, out = sh('cat index.tsv; python3 $SCRIPT choose --index index.tsv --pile pile0', 'step 2A.3: choose')
check(rc == 0, 'choose')
m = re.search(r'Chosen: committed configuration from (\S+) \((\S+) (\S+)\)', out)
check(m is not None, 'choose has chosen the committed configuration')
fname, host, path = m.group(1), m.group(2), m.group(3)
copy_line = re.search(r'^Copy to node (\S+): bridge_offline_failover.py (.*)$', out, re.M)
check(copy_line is not None and copy_line.group(1) == host, 'choose names the files to copy to the worker node')
next_line = re.search(r'^Next: (.*)$', out, re.M)
check(next_line is not None, 'choose prints the next command')
home = os.path.join(store, host, 'home'); os.makedirs(home)
for f in copy_line.group(2).split():
    shutil.copy(f, home)
shutil.copy(env['SCRIPT'], home)
meta = os.path.basename(fname)

# on the worker node, the command printed by choose as it is
rc, _ = sh(next_line.group(1), 'step 3: failover on ' + host, cwd=home, host=host)
check(rc == 0, 'failover')
rc, out = sh(subst(find('written.json'), PATH=path), 'step 4: write + verify', cwd=home, host=host)
check(rc == 0 and last_line(out) == 'OK', 'write + verify must end with OK')
rollback = find('--from-json <файл с исходными метаданными>')
rc, out = sh(subst(rollback.replace('<файл с исходными метаданными>', meta), PATH=path), 'rollback', cwd=home,
             host=host)
check(rc == 0 and last_line(out) == 'RESTORED', 'rollback must end with RESTORED')
rc, out = sh(subst(find('written.json'), PATH=path).split('\n', 1)[1], 'verify after rollback (must be MISMATCH)',
             cwd=home, host=host)
check(rc == 1 and last_line(out) == 'MISMATCH', 'verify after rollback must end with MISMATCH')

# an original committed configuration without PrevConfig: `metadata write` alone would give it the new one as its
# parent (another fingerprint); the rollback of README restores it as it was
nopc = json.load(open(os.path.join(home, meta)))
del nopc['CommittedStorageConfig']['PrevConfig']
json.dump(nopc, open(os.path.join(home, 'orig-nopc.json'), 'w'))
rc, _ = sh(subst(find('written.json'), PATH=path), 'write the new metadata again', cwd=home, host=host)
check(rc == 0, 'write the new metadata again')
rc, out = sh(subst(rollback.replace('<файл с исходными метаданными>', 'orig-nopc.json'), PATH=path),
             'rollback of an original without PrevConfig', cwd=home, host=host)
check(rc == 0 and last_line(out) == 'RESTORED', 'rollback without PrevConfig must end with RESTORED')
rc, _ = sh(subst(find('written.json'), PATH=path), 'write the new metadata again', cwd=home, host=host)
check(rc == 0, 'write the new metadata again')
rc, out = sh(subst(rollback.replace('<файл с исходными метаданными>', 'orig-nopc.json'), PATH=path)
             .replace('sudo $YDBD admin bs disk metadata clean', 'true'), 'the same without metadata clean (must be DIFFERENT)', cwd=home,
             host=host)
check(rc == 1 and last_line(out) == 'DIFFERENT', 'the rollback without metadata clean must end with DIFFERENT')
print('systemctl calls:'); print(open(os.path.join(store, 'systemctl.log')).read())
shutil.rmtree(tmp)
print('SIMULATION OK')
