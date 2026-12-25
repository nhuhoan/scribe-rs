#!/usr/bin/env python3
"""Runs the original scribed and scribe-rs on the same configurations and compares results.

Usage: compare-original.py ORIGINAL_SCRIBED SCRIBE_RS [RANDOM_CASES [SEED]]
Needs the Python thrift package, and a C compiler for the scenarios that move the clock.
"""
import concurrent.futures, os, pathlib, random, re, signal, socket, struct, subprocess, sys, tempfile, threading, time
from thrift.protocol import TBinaryProtocol
from thrift.transport import TSocket, TTransport
from thrift.Thrift import TType, TMessageType

BINARIES = {'original': os.path.abspath(sys.argv[1]), 'rust': os.path.abspath(sys.argv[2])}

def port():
    with socket.socket() as s:
        s.bind(('127.0.0.1', 0)); return s.getsockname()[1]

class Client:
    def __init__(self, port):
        for _ in range(200):
            try:
                self.t = TTransport.TFramedTransport(TSocket.TSocket('127.0.0.1', port)); self.t.open(); break
            except TTransport.TTransportException: time.sleep(.05)
        else: raise RuntimeError('server did not start')
        self.p = TBinaryProtocol.TBinaryProtocol(self.t)
    def call(self, name, entries=None):
        p = self.p
        p.writeMessageBegin(name, TMessageType.CALL, 1); p.writeStructBegin('a')
        if entries is not None:
            p.writeFieldBegin('messages', TType.LIST, 1); p.writeListBegin(TType.STRUCT, len(entries))
            for category, message in entries:
                p.writeStructBegin('LogEntry')
                p.writeFieldBegin('category', TType.STRING, 1); p.writeString(category); p.writeFieldEnd()
                p.writeFieldBegin('message', TType.STRING, 2); p.writeBinary(message); p.writeFieldEnd()
                p.writeFieldStop(); p.writeStructEnd()
            p.writeListEnd(); p.writeFieldEnd()
        p.writeFieldStop(); p.writeStructEnd(); p.writeMessageEnd(); p.trans.flush()
        _, kind, _ = p.readMessageBegin(); assert kind == TMessageType.REPLY, name
        p.readStructBegin(); _, kind, _ = p.readFieldBegin()
        if kind == TType.MAP:
            _, _, n = p.readMapBegin(); value = {}
            for _ in range(n):
                key = p.readString(); value[key] = p.readI64()
        else: value = p.readI32() if kind == TType.I32 else p.readString()
        p.readFieldEnd(); p.readFieldBegin(); p.readMessageEnd()
        return value

def start(which, root, text, listen, env=None):
    root.mkdir(parents=True, exist_ok=True)
    # The original ignores the options it does not know, so both read the same file.
    text = f'''port={listen}
grpc_listen_addr=127.0.0.1:{port()}
metrics_addr=127.0.0.1:{port()}
buffer_dir={root}/journal
check_interval=1
''' + text.replace('ROOT', f'{root}/out')
    (root / 'scribe.conf').write_text(text)
    log = open(root / 'log', 'ab')
    server = subprocess.Popen([BINARIES[which], '-c', str(root / 'scribe.conf')], stdout=log, stderr=log, env=dict(os.environ, **(env or {})))
    return server, Client(listen)

def tree(root):
    out = root / 'out'; result = {}
    for path in sorted(out.rglob('*')):
        name = str(path.relative_to(out))
        # Lock files and category manifests exist only in scribe-rs.
        if path.name.startswith('.') or path.name == 'category.json': continue
        if path.is_symlink(): result[name] = 'link ' + os.readlink(path)
        elif path.is_file() and path.stat().st_size: result[name] = path.read_bytes().replace(str(out).encode(), b'ROOT')
    return result

def settle(roots):
    """Waits until both trees agree, or until neither changes any more."""
    last, since = None, time.time()
    while True:
        now = [tree(r) for r in roots]
        if now != last: last, since = now, time.time()
        if time.time() - since > (2.5 if now[0] == now[1] else 6): return now
        time.sleep(.2)

COUNTERS = ('received good', 'received bad', 'received blank category', 'lost', 'ignored', 'sent', 'denied for rate', 'denied for queue size')
def counters(client):
    values = client.call('getCounters')
    return {k: v for k, v in values.items() if k.rsplit(':', 1)[-1] in COUNTERS and ':' in k and v}

def store(body): return f'<store>\n{body}\n</store>\n'
FILE = 'type=file\nadd_newlines=1\nmax_write_interval=2\ntarget_write_size=100000000\n'
def numbered(category, n=40): return [(category, b'%s message %03d' % (category.encode(), i)) for i in range(n)]
KEYS = [b'1:a', b'7:b', b'-5:c', b'abc:d', b':empty', b'none', b'999999999999:e', b'\xc3\xa9\xff:f', b' 12:g', b'150:h']

CASES = {
    'exact, default and rotation': (
        store('category=app\nfile_path=ROOT/app\nbase_filename=app\nmax_size=200\n' + FILE)
        + store('category=default\nfile_path=ROOT/default\nbase_filename=ignored\n' + FILE),
        [numbered('app') + numbered('other', 3) + numbered('third', 3)]),
    'split writes': (
        store('category=app\nfile_path=ROOT\nbase_filename=x\nmax_size=500\nmax_write_size=60\nwrite_category=yes\nwrite_meta=yes\n' + FILE),
        [numbered('app')]),
    'overlapping prefixes': (
        store('category=ab*\nfile_path=ROOT/long\n' + FILE) + store('category=a*\nfile_path=ROOT/short\n' + FILE)
        + store('category=abc\nfile_path=ROOT/exact\nbase_filename=e\n' + FILE),
        [numbered('abc', 2) + numbered('abd', 2) + numbered('ax', 2)]),
    'category list': (
        store('categories=one two th*\nfile_path=ROOT\nbase_filename=b\nsub_directory=s\n' + FILE),
        [numbered('one', 2) + numbered('two', 2) + numbered('three', 2)]),
    'one thread per store': (
        'new_thread_per_category=no\n' + store('categories=one two\nfile_path=ROOT/list\nbase_filename=b\nwrite_category=yes\n' + FILE)
        + store('category=default\nfile_path=ROOT/default\nbase_filename=d\n' + FILE),
        [numbered('one', 2) + numbered('two', 2) + numbered('x', 2) + numbered('y', 2)]),
    'two stores, one category': (
        store('category=a\nfile_path=ROOT/1\nbase_filename=x\n' + FILE) + store('category=a\nfile_path=ROOT/2\nbase_filename=x\n' + FILE),
        [numbered('a', 3)]),
    'multi': (
        store('category=a\ntype=multi\nreport_success=any\n<store0>\nfile_path=ROOT/0\nbase_filename=x\n' + FILE
              + '</store0>\n<store1>\nfile_path=ROOT/1\nbase_filename=x\n' + FILE + '</store1>'),
        [numbered('a', 3)]),
    'multifile and thriftfile': (
        store('category=m*\ntype=multifile\nfile_path=ROOT/m\nadd_newlines=1') + store('category=t\ntype=thriftfile\nfile_path=ROOT/t\nbase_filename=t'),
        [numbered('m1', 2) + numbered('m2', 2) + numbered('t', 3)]),
    'unmatched, blank and null': (
        store('category=n\ntype=null') + store('category=f\nfile_path=ROOT\nbase_filename=f\n' + FILE),
        [numbered('n', 3) + numbered('nowhere', 2) + [('', b'blank')] + numbered('f', 1)]),
    'sloppy syntax': (
        'nonsense\nunknown_option=1\n<store> # comment\ncategory=a # comment\nfile_path=/nowhere\nfile_path=ROOT\nbase_filename=x\nmax_size=0x40\n'
        + FILE + 'smth\n</stroe>\n', [numbered('a', 8)]),
}
for kind in ('key_hash', 'key_modulo', 'key_range', 'context_log'):
    messages = KEYS if kind != 'context_log' else [b'a\x01b\x01c\x01%s\x01rest' % k.split(b':')[0] for k in KEYS] + KEYS
    for remove in ('no', 'yes') if kind != 'context_log' else ('no',):
        CASES[f'bucket {kind}, remove_key={remove}'] = (
            store(f'category=b\ntype=bucket\nnum_buckets=3\nbucket_type={kind}\nbucket_range=300\ndelimiter=58\nremove_key={remove}\nbucket_subdir=bkt\n'
                  'bucket_offset=5\nmax_write_interval=2\n<bucket>\ntype=file\nadd_newlines=1\nfile_path=ROOT\nbase_filename=x\n</bucket>'),
            [[('b', m) for m in messages]])

def stop(server):
    server.send_signal(signal.SIGKILL); server.wait()

def simple(name, **options): return compare(*CASES[name], **options)

def compare(text, batches, normal=lambda files: files, extra={}):
    """`extra`: counters that only scribe-rs reports, and their values."""
    with tempfile.TemporaryDirectory(prefix='scribe-compare-') as temp:
        roots = [pathlib.Path(temp) / w for w in BINARIES]; servers = []
        try:
            for which, root in zip(BINARIES, roots): servers.append(start(which, root, text, port()))
            time.sleep(.3)
            codes = [[client.call('Log', b) for b in batches] for _, client in servers]
            trees = [normal(t) for t in settle(roots)]; counts = [counters(client) for _, client in servers]
            problems = []
            problems += [f'{k} is not {v}' for k, v in extra.items() if counts[1].pop(k, None) != v]
            if codes[0] != codes[1]: problems.append(f'results {codes}')
            if counts[0] != counts[1]: problems.append(f'counters\n    original {counts[0]}\n    rust     {counts[1]}')
            for file in sorted(set(trees[0]) | set(trees[1])):
                a, b = (t.get(file) for t in trees)
                if a != b: problems.append(f'{file}\n    original {a!r:.300}\n    rust     {b!r:.300}')
            if not trees[0] : problems.append('no output to compare')
            return problems
        finally:
            for server, _ in servers: stop(server)

def outage(options, header=''):
    """Upstream down, then up. Both must spool identically, survive SIGKILL and deliver once back,
    also when each one takes over the other's spool."""
    text = header + store('category=default\ntype=buffer\nretry_interval=1\nretry_interval_range=1\nmax_write_interval=2\ntarget_write_size=100000000\n' + options + '''
<primary>
type=network
remote_host=127.0.0.1
remote_port=UPSTREAM
</primary>
<secondary>
type=file
file_path=ROOT
max_size=300
</secondary>''')
    messages = numbered('a', 20) + numbered('b', 20) + [('a', b'\xff\x00binary\n')]
    problems = []
    with tempfile.TemporaryDirectory(prefix='scribe-compare-') as temp:
        temp = pathlib.Path(temp); roots = [temp / w for w in BINARIES]; ups = [port(), port()]; servers = []
        try:
            for which, root, up in zip(BINARIES, roots, ups): servers.append(start(which, root, text.replace('UPSTREAM', str(up)), port()))
            time.sleep(.3)
            for _, client in servers: assert client.call('Log', messages) == 0
            trees = settle(roots)
            if trees[0] != trees[1] or not trees[0]:
                problems.append('spool files\n' + '\n'.join(f'    {w} {[(k, len(v)) for k, v in t.items()]}' for w, t in zip(BINARIES, trees)))
            status = [client.call('getStatus') for _, client in servers]
            if status[0] != status[1]: problems.append(f'status during outage {status}')
            for server, _ in servers: stop(server)
            servers.clear()
            # Swap the spools, then let a scribe of the other kind receive them.
            for which, root, up, other in zip(BINARIES, roots, ups, reversed(list(BINARIES))):
                sink = store('category=default\nfile_path=ROOT\n' + FILE)
                servers.append(start(other, temp / f'sink-{which}', sink, up))
                servers.append(start(other, root, text.replace('UPSTREAM', str(up)), port()))
            # The original resumes a backlog only when its category receives a new record.
            for _, client in servers[1::2]: assert client.call('Log', [('a', b'again'), ('b', b'again')]) == 0
            sinks = [temp / f'sink-{w}' for w in BINARIES]
            for _ in range(150):
                got = [tree(s) for s in sinks]
                if all(sum(v.count(b'\n') for v in g.values() if isinstance(v, bytes)) >= 44 for g in got): break
                time.sleep(.2)
            if 'streaming' not in options and got[0] != got[1]: problems.append(f'delivered\n    original spool {str(got[0])[:400]}\n    rust spool     {str(got[1])[:400]}')
            if 'streaming' in options: got = [{k: sorted(v.split(b'\n')) if isinstance(v, bytes) else v for k, v in g.items()} for g in got]
            expected = b''.join(m + b'\n' for c, m in messages if c == 'a') + b'again\n'
            if 'streaming' in options: expected = sorted(expected.split(b'\n'))
            for w, g in zip(BINARIES, got):
                if g.get('a/a_00000') != expected: problems.append(f'{w} spool: wrong delivery {str(g)[:300]}')
        finally:
            for server, _ in servers: stop(server)
    return problems

def status():
    """An unreachable upstream sets WARNING unless ignore_network_error=yes; records are kept."""
    problems = []
    for ignore, expected in (('no', 5), ('yes', 2)):
        text = store('category=a\ntype=buffer\n<primary>\ntype=network\nremote_host=127.0.0.1\nremote_port=1\n'
                     f'ignore_network_error={ignore}\n</primary>\n<secondary>\ntype=file\nfile_path=ROOT\nbase_filename=x\n</secondary>')
        with tempfile.TemporaryDirectory(prefix='scribe-compare-') as temp:
            roots = [pathlib.Path(temp) / w for w in BINARIES]; servers = []
            try:
                for which, root in zip(BINARIES, roots): servers.append(start(which, root, text, port()))
                for _, client in servers: client.call('Log', numbered('a', 3))
                trees = settle(roots); got = [client.call('getStatus') for _, client in servers]
                if got != [expected] * 2 or trees[0] != trees[1] or not trees[0]: problems.append(f'ignore={ignore}: {got} {trees}')
            finally:
                for server, _ in servers: stop(server)
    return problems

def batching():
    """Bytes or seconds, whichever comes first."""
    problems = []; text = store('category=a\ntype=file\nfile_path=ROOT\nbase_filename=x\ntarget_write_size=1000\nmax_write_interval=4')
    for which in BINARIES:
        with tempfile.TemporaryDirectory(prefix='scribe-compare-') as temp:
            root = pathlib.Path(temp); server, client = start(which, root, text, port())
            def size(): return sum(len(v) for v in tree(root).values() if isinstance(v, bytes))
            def took(expected):
                begin = time.time()
                while size() < expected and time.time() - begin < 8: time.sleep(.02)
                return time.time() - begin
            try:
                client.call('Log', [('a', b'x' * 1000)]); big = took(1000)
                client.call('Log', [('a', b'y' * 10)]); time.sleep(1.5); early = size(); small = took(1010)
                print(f'  {which}: 1000 bytes written after {big:.2f} s, 10 bytes after {1.5 + small:.2f} s')
                if big > 1 or early != 1000 or small > 4.5: problems.append(f'{which}: {big:.2f} {early} {small:.2f}')
            finally: stop(server)
    return problems


class Upstream:
    """A minimal upstream: records Log requests and answers getMapping."""
    def __init__(self, listen=None, mapping=None, drop=False):
        self.messages, self.connects, self.mapping, self.drop = [], [], mapping or {}, drop
        self.s = socket.socket(); self.s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.s.bind(('127.0.0.1', listen or 0)); self.s.listen(50); self.port = self.s.getsockname()[1]
        threading.Thread(target=self.accept, daemon=True).start()
    def accept(self):
        while True:
            try: c, _ = self.s.accept()
            except OSError: return
            self.connects.append(time.time())
            if self.drop: c.close(); continue
            threading.Thread(target=self.serve, args=(c,), daemon=True).start()
    def serve(self, c):
        def read(n):
            data = b''
            while len(data) < n:
                part = c.recv(n - len(data))
                if not part: raise EOFError
                data += part
            return data
        try:
            while True:
                t = TTransport.TMemoryBuffer(read(struct.unpack('>I', read(4))[0])); p = TBinaryProtocol.TBinaryProtocol(t)
                name, _, seq = p.readMessageBegin(); got = []
                if name == 'Log':
                    p.readFieldBegin(); _, n = p.readListBegin()
                    for _ in range(n):
                        entry = {}
                        while True:
                            _, kind, field = p.readFieldBegin()
                            if kind == TType.STOP: break
                            entry[field] = p.readBinary()
                        got.append((entry[1].decode(), entry[2]))
                out = TTransport.TMemoryBuffer(); q = TBinaryProtocol.TBinaryProtocol(out)
                q.writeMessageBegin(name, TMessageType.REPLY, seq)
                if name == 'Log': q.writeFieldBegin('r', TType.I32, 0); q.writeI32(0)
                else:
                    q.writeFieldBegin('r', TType.MAP, 0); q.writeMapBegin(TType.I32, TType.STRUCT, len(self.mapping))
                    for bucket, port in self.mapping.items():
                        q.writeI32(bucket); q.writeFieldBegin('host', TType.STRING, 2); q.writeString('127.0.0.1')
                        q.writeFieldBegin('port', TType.I32, 3); q.writeI32(port); q.writeFieldStop()
                q.writeFieldStop(); q.writeMessageEnd()
                self.messages += got; c.sendall(struct.pack('>I', len(out.getvalue())) + out.getvalue())
        except (EOFError, OSError): c.close()

def wait(condition, seconds=20):
    end = time.time() + seconds
    while time.time() < end and not condition(): time.sleep(.05)
    return condition()

def each(text, action, env=None):
    """Runs action(client, root, server) against both servers at once and returns both results."""
    with tempfile.TemporaryDirectory(prefix='scribe-compare-') as temp, concurrent.futures.ThreadPoolExecutor(2) as pool:
        def run(which):
            root = pathlib.Path(temp) / which; value = text(which) if callable(text) else text
            server, client = start(which, root, value, port(), env(root) if env else None)
            try: return action(client, root, which)
            finally: stop(server)
        return list(pool.map(run, BINARIES))

def same(results, **expected):
    problems = [] if results[0] == results[1] else [f'original {results[0]!r:.900}\n    rust     {results[1]!r:.900}']
    if 'expected' in expected and results[0] != expected['expected']: problems.append(f'the original is unexpected: {results[0]!r:.500}')
    return problems

def rate():
    def action(client, root, which):
        codes = []
        for sizes in ([4, 4, 4, 2, 1], [5, 6, 5, 40, 1]):
            time.sleep(1.05 - time.time() % 1)  # Start of a wall-clock second.
            codes += [client.call('Log', numbered('a', n)) for n in sizes]
        time.sleep(3); return codes, counters(client), tree(root)
    return same(each('max_msg_per_second=10\n' + store('category=a\nfile_path=ROOT\nbase_filename=x\n' + FILE), action))

def queue_limit():
    def action(client, root, which):
        time.sleep(3.2 - time.time() % 1); message = b'x' * 60
        codes = [client.call('Log', [(c, message)]) for c in ('a', 'a', 'a', 'z', 'z')]
        time.sleep(4); codes += [client.call('Log', [(c, message)]) for c in ('z', 'z', 'a')]
        time.sleep(4); return codes, counters(client), tree(root)
    body = 'type=file\nadd_newlines=1\nmax_write_interval=3\ntarget_write_size=1000000\n'
    return same(each('max_queue_size=100\n' + store('category=a\nfile_path=ROOT/a\nbase_filename=x\n' + body)
                     + store('category=default\nfile_path=ROOT/d\n' + body), action))

NETWORK = 'type=network\nremote_host=127.0.0.1\nremote_port=%d\n'
def direct(must_succeed):
    """A network store without a buffer: queued in memory, or lost with must_succeed=no."""
    ports = {w: port() for w in BINARIES}
    def action(client, root, which):
        client.call('Log', numbered('a', 5)); time.sleep(3.5)
        during = client.call('getStatus'), counters(client); up = Upstream(ports[which])
        client.call('Log', numbered('late', 0) + [('a', b'late')]); wait(lambda: up.messages and up.messages[-1][1] == b'late'); time.sleep(1.5)
        return during, up.messages, counters(client)
    results = each(lambda w: store(f'category=a\nmust_succeed={must_succeed}\n' + NETWORK % ports[w]), action)
    lost = [('a', b'late')]; kept = numbered('a', 5) + lost
    return same(results) + ([] if results[0][1] == (kept if must_succeed == 'yes' else lost) else [f'original delivered {results[0][1]}'])

def dead_bucket():
    """One of three buckets is down: the others receive everything once, the rest follows later."""
    ports = {w: [port() for _ in range(4)] for w in BINARIES}; messages = [('b', b'%d:x' % i) for i in range(30)]
    def action(client, root, which):
        ups = [Upstream(p) for p in ports[which][:3]]; client.call('Log', messages); time.sleep(5)
        during = [u.messages[:] for u in ups]; ups.append(Upstream(ports[which][3])); time.sleep(5)
        return during, [sorted(u.messages) for u in ups]
    results = each(lambda w: store('category=b\ntype=bucket\nnum_buckets=3\nbucket_type=key_modulo\ndelimiter=58\nmax_write_interval=2\n'
                   + ''.join(f'<bucket{i}>\n{NETWORK % p}</bucket{i}>\n' for i, p in enumerate(ports[w]))), action)
    return same(results) + ([] if sum(map(len, results[0][1])) == 30 and results[0][1][3] else ['the original lost or repeated records'])

def no_replay(secondary):
    ports = {w: port() for w in BINARIES}
    def action(client, root, which):
        client.call('Log', numbered('a', 5)); wait(lambda: any(isinstance(v, bytes) for v in tree(root).values()), 6); up = Upstream(ports[which]); time.sleep(5)
        client.call('Log', [('a', b'late')]); wait(lambda: up.messages); time.sleep(2)
        return tree(root), up.messages, client.call('getStatus')
    return same(each(lambda w: store('category=a\ntype=buffer\nreplay_buffer=no\nretry_interval=1\nretry_interval_range=1\n<primary>\n' + NETWORK % ports[w]
                + '</primary>\n<secondary>\n' + secondary + '</secondary>'), action))

def upstreams(options):
    """Lists with a dead member, connection pools and namespaced options."""
    ups = {w: Upstream() for w in BINARIES}
    def text(which):
        dead, live = port(), ups[which].port
        return 'network::timeout=3000\n' + ''.join(store(f'category={c}\ntype=network\n' + options.format(dead=dead, live=live)) for c in 'ab')
    def action(client, root, which):
        for n in range(4): client.call('Log', [('a', b'a%d' % n), ('b', b'b%d' % n)]); time.sleep(.6)
        wait(lambda: len(ups[which].messages) >= 8, 25); time.sleep(1)
        return sorted(ups[which].messages), counters(client), client.call('getStatus')
    return same(each(text, action))

def updater():
    """bucket_updater: destinations come from getMapping and follow a changed mapping."""
    parts = {}
    for which in BINARIES:
        sinks = [Upstream() for _ in range(4)]; parts[which] = sinks, Upstream(mapping={i: s.port for i, s in enumerate(sinks)})
    def text(which):
        return ('network::dynamic_config_type=thrift_bucket\nnetwork::bucket_updater_host=127.0.0.1\nnetwork::bucket_updater_ttl=1\n'
                f'network::bucket_updater_port={parts[which][1].port}\n'
                + store('category=b\ntype=bucket\nnum_buckets=3\nbucket_type=key_hash\ndelimiter=58\n'
                        + ''.join(f'<bucket{i}>\ntype=network\n</bucket{i}>\n' for i in range(4))))
    messages = [('b', b'%d:x' % i) for i in range(20)] + [('b', b'no key')]
    def action(client, root, which):
        sinks, mapper = parts[which]; client.call('Log', messages); wait(lambda: sum(len(s.messages) for s in sinks) >= 21)
        first = [list(s.messages) for s in sinks]; mapper.mapping = {i: sinks[3 - i].port for i in range(4)}; time.sleep(4)
        client.call('Log', messages); wait(lambda: sum(len(s.messages) for s in sinks) >= 42)
        return first, [s.messages[len(f):] for s, f in zip(sinks, first)]
    results = each(text, action)
    return same(results) + ([] if results[0][0] == results[0][1][::-1] and all(results[0][0]) else ['the original did not follow the mapping'])

def backoff():
    """Reconnect times of adaptive_backoff: growth from 5 s by sqrt(2) up to the maximum."""
    ups = {w: Upstream(drop=True) for w in BINARIES}
    def action(client, root, which):
        client.call('Log', numbered('a', 2)); time.sleep(27); times = []
        for t in ups[which].connects:
            if not times or t - times[-1] > 1.5: times.append(t)
        return [round(b - a, 1) for a, b in zip(times, times[1:])]
    results = each(lambda w: store('category=a\ntype=buffer\nadaptive_backoff=yes\nmin_retry_interval=1\nmax_retry_interval=9\nmax_random_offset=1\n<primary>\n'
                   + NETWORK % ups[w].port + '</primary>\n<secondary>\ntype=file\nfile_path=ROOT\nbase_filename=x\n</secondary>'), action)
    print(f'  reconnect intervals: original {results[0]}, rust {results[1]}')
    close = len(results[0]) >= 2 and all(abs(a - b) <= 2.1 for a, b in zip(*results)) and abs(len(results[0]) - len(results[1])) <= 1
    return [] if close else [str(results)]

def pressure(busy):
    """flush_streaming: while the queue exceeds its share, new records pass and the backlog waits."""
    ports = {w: port() for w in BINARIES}
    def action(client, root, which):
        for n in range(6): client.call('Log', [('a', b'old%d' % n + b'.' * 60)]); time.sleep(1.2)
        up = Upstream(ports[which]); end = time.time() + 9
        while time.time() < end:
            if busy: client.call('Log', [('a', b'new' + b'.' * 300)])
            time.sleep(.05)
        old = sum(m.startswith(b'old') for _, m in up.messages); new = len(up.messages) - old
        return ('replayed' if old == 6 else 'held' if old <= 1 else f'{old} of 6'), new > 0
    return same(each(lambda w: 'max_queue_size=100000\n' + store('category=a\ntype=buffer\nflush_streaming=yes\nbuffer_bypass_max_ratio=0.002\nretry_interval=1\n'
        'retry_interval_range=1\nmax_write_interval=1\ntarget_write_size=100000000\n<primary>\n' + NETWORK % ports[w]
        + '</primary>\n<secondary>\ntype=file\nfile_path=ROOT\nbase_filename=x\nmax_size=10\n</secondary>'), action))

def reinitialize(client):
    client.p.writeMessageBegin('reinitialize', TMessageType.ONEWAY, 1); client.p.writeStructBegin('a'); client.p.writeFieldStop(); client.p.writeMessageEnd(); client.t.flush()

def counters_after_reload():
    def action(client, root, which):
        client.call('Log', numbered('a', 3) + numbered('b', 2)); time.sleep(2); reinitialize(client); time.sleep(2)
        client.call('Log', numbered('a', 4) + [('', b'x')]); time.sleep(2); return counters(client)
    return same(each(store('category=default\ntype=null'), action))

def reload():
    """reinitialize while clients are sending: every acknowledged record is stored exactly once."""
    text = store('category=a\nfile_path=ROOT/one\nbase_filename=x\n' + FILE.replace('interval=2', 'interval=1'))
    def action(client, root, which):
        sent, done = [], threading.Event(); listen = client.t._TFramedTransport__trans.port
        def load(k):
            c = Client(listen); n = 0
            while not done.is_set():
                message = b'%d-%d' % (k, n); n += 1
                if c.call('Log', [('a', message)]) == 0: sent.append(message)
                time.sleep(.002)
        threads = [threading.Thread(target=load, args=(k,)) for k in range(4)]
        for t in threads: t.start()
        conf = root / 'scribe.conf'
        for target in ('two', 'one', 'three'):
            time.sleep(.7); conf.write_text(re.sub(r'(?<=/out/)\w+', target, conf.read_text()))
            reinitialize(client)
        time.sleep(1); done.set()
        for t in threads: t.join()
        time.sleep(2.5); files = tree(root)
        stored = sorted(l for k, v in files.items() if isinstance(v, bytes) for l in v.split(b'\n') if l)
        return stored == sorted(sent) or f'{len(sent)} acknowledged, {len(stored)} stored', sorted({k.split('/')[0] for k in files})
    return same(each(text, action), expected=(True, ['one', 'three', 'two']))

CLOCK = r"""
#define _GNU_SOURCE
#include <dlfcn.h>
#include <errno.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/syscall.h>
#include <sys/time.h>
#include <time.h>
#include <unistd.h>
static long offset(void) { long n = 0; FILE *f = fopen(getenv("CLOCK_OFFSET"), "r"); if (f) { if (fscanf(f, "%ld", &n) != 1) n = 0; fclose(f); } return n; }
int clock_gettime(clockid_t id, struct timespec *t) { int r = syscall(SYS_clock_gettime, id, t); if (id == CLOCK_REALTIME && !r) t->tv_sec += offset(); return r; }
time_t time(time_t *out) { struct timespec t; clock_gettime(CLOCK_REALTIME, &t); if (out) *out = t.tv_sec; return t.tv_sec; }
int gettimeofday(struct timeval *v, void *z) { struct timespec t; clock_gettime(CLOCK_REALTIME, &t); v->tv_sec = t.tv_sec; v->tv_usec = t.tv_nsec / 1000; return 0; }
int pthread_cond_timedwait(pthread_cond_t *c, pthread_mutex_t *m, const struct timespec *t) {
  static int (*real)(pthread_cond_t *, pthread_mutex_t *, const struct timespec *);
  if (!real) real = dlvsym(RTLD_NEXT, "pthread_cond_timedwait", "GLIBC_2.3.2");
  struct timespec at = *t; at.tv_sec -= offset(); return real(c, m, &at);
}
"""
def calendar(options, moments):
    """Moves the clock of both servers through `moments` (day, hour, minute), logging once at each."""
    if subprocess.run(['cc', '--version'], capture_output=True).returncode: return ['needs a C compiler']
    with tempfile.TemporaryDirectory(prefix='scribe-clock-') as temp:
        temp = pathlib.Path(temp); (temp / 'c.c').write_text(CLOCK)
        subprocess.run(['cc', '-shared', '-fPIC', '-O1', '-w', '-o', temp / 'c.so', temp / 'c.c', '-ldl'], check=True)
        base = 1893456000  # 2030-01-01 00:00 UTC
        def move(root, moment):
            day, hour, minute = moment; now = base + day * 86400 + hour * 3600 + minute * 60
            (root / 'new').write_text(str(now - int(time.time()))); (root / 'new').rename(root / 'offset')
        def env(root):
            root.mkdir(parents=True); move(root, moments[0])
            return {'LD_PRELOAD': str(temp / 'c.so'), 'CLOCK_OFFSET': str(root / 'offset'), 'TZ': 'UTC'}
        def action(client, root, which):
            for moment in moments:
                move(root, moment); time.sleep(2.6); client.call('Log', [('a', b'day %d %02d:%02d' % moment)]); time.sleep(1.6)
            return tree(root)
        results = each(store('category=a\nfile_path=ROOT\nbase_filename=x\nwrite_meta=yes\ntype=file\nadd_newlines=1\n' + options), action, env)
        return same(results) + ([] if len(results[0]) > 2 else [f'no rotation happened: {results[0]}'])

def normal(files):
    """Drops the only values that depend on the clock or are miscounted by the original."""
    return {k: re.sub(rb'^[\d:-]+ wrote (<\d+> bytes in )<\d+>', rb'\1', v, flags=re.M) if k.endswith('scribe_stats') else v for k, v in files.items()}

def random_case(seed):
    """A random configuration tree and random records for it."""
    rng = random.Random(seed); serial = iter(range(1000)); threads = rng.random() < .7
    def maybe(p, text): return text + '\n' if rng.random() < p else ''
    def file(plain):
        size = rng.choice(['', '', 'max_size=0\n', 'max_size=40\n', 'max_size=150\n', 'max_size=400\n', 'max_size=150\nmax_write_size=30\n'])
        return (f'file_path=ROOT/{next(serial)}\nadd_newlines={rng.choice("01")}\n' + (maybe(.8, 'base_filename=' + rng.choice(['x', 'my.log', 'a_b'])) if plain else 'base_filename=x\n')
                + size + ('' if size else maybe(.2, f'chunk_size={rng.choice([20, 64])}')) + maybe(.2, 'write_category=yes') + maybe(.2, 'write_meta=yes') + maybe(.2, 'write_stats=yes')
                + maybe(.2, 'create_symlink=no') + maybe(.2, 'base_symlink_name=link') + maybe(.2, 'sub_directory=sub') + maybe(.2, 'rotate_on_reopen=yes')
                + maybe(.2, 'rotate_period=' + rng.choice(['daily', 'hourly', '5h', '2w', '90m', '100000'])))
    def body(depth, copied):
        kind = rng.choice(['file'] * 5 + ['thriftfile', 'null', 'multifile', 'thriftmultifile'] + ['bucket', 'bucket', 'multi', 'multi', 'category'] * (depth < 2))
        if kind in ('file', 'multifile'): return f'type={kind}\n' + file(True)
        if 'thrift' in kind: return f'type={kind}\nfile_path=ROOT/{next(serial)}\nbase_filename=t\nadd_newlines=1\n' + maybe(.3, 'chunk_size=128') + maybe(.4, 'max_size=60') + maybe(.2, 'write_stats=yes') + ('' if copied or kind != 'thriftfile' else maybe(.2, 'use_simple_file=1'))  # Copies lose it in the original (a bug).
        if kind == 'null': return 'type=null\n'
        if kind == 'category': return 'type=category\n<model>\n' + body(depth + 1, True) + '</model>\n'
        if kind == 'multi':
            first = rng.choice([0, 1])
            return 'type=multi\n' + maybe(.5, 'report_success=' + rng.choice(['all', 'any'])) + ''.join(f'<store{first + i}>\n{body(depth + 1, copied)}</store{first + i}>\n' for i in range(rng.randint(1, 3)))
        # Copies of a bucket store lose remove_key and bucket_range in the original (a bug).
        kinds = ['key_hash', 'key_modulo', 'context_log'] + ['key_range'] * (not copied); how = rng.choice(kinds); n = rng.randint(1, 4)
        head = f'type=bucket\nbucket_type={how}\nnum_buckets={n}\nbucket_range={rng.choice([7, 100])}\n' + maybe(.7, 'delimiter=' + rng.choice(['58', '0x3a', '32', '0', '999']))
        if not copied and how != 'context_log': head += maybe(.4, 'remove_key=yes')
        if rng.random() < .5: return head + 'bucket_subdir=b\n' + maybe(.4, 'bucket_offset=3') + maybe(.4, 'failure_bucket=bad') + '<bucket>\ntype=file\n' + file(False) + '</bucket>\n'
        return head + ''.join(f'<bucket{i}>\n{body(depth + 1, copied)}</bucket{i}>\n' for i in range(n + 1))
    names = ['category=a', 'category=ab', 'category=default', 'category=a*', 'category=ab*', 'categories=a zz', 'categories=b* default', 'category=ab\ncategories=x']
    text = '' if threads else 'new_thread_per_category=no\n'
    for name in rng.sample(names, rng.randint(1, 4)):
        copied = threads and name not in ('category=a', 'category=ab')
        text += store(name + '\nmax_write_interval=2\ntarget_write_size=100000000\n' + body(0, copied))
    def message():
        if rng.random() < .1: return bytes(rng.randrange(256) for _ in range(rng.randint(1, 90)))
        key = rng.choice([b'', b'5', b'12', b'-3', b'key', b' 7', b'99999999999999999999', b'0', b'a\x01b\x01c\x01%d\x01d' % rng.randint(0, 99), bytes([200, 201])])
        return key + rng.choice([b':', b' ', b'', b'::']) + b'payload' * rng.randint(0, 4)
    messages = [(rng.choice(['a', 'ab', 'abc', 'ax', 'b', 'bc', 'x', 'zz', 'other', '']), message()) for _ in range(40)]
    # The original writes empty messages only once the queue of the category also holds others.
    return text, [[m for m in messages if any(c == m[0] and text for c, text in messages)]]

def randomized(seed):
    text, batches = random_case(seed)
    # A batch may straddle a flush of the original by chance; a real difference repeats.
    for _ in range(2):
        problems = compare(text, batches, normal)
        if not problems or problems == ['no output to compare']: return []
    return problems + ['configuration\n' + text]

jobs = {name: (simple, name) for name in CASES}
jobs['outage'] = (outage, ''); jobs['outage, flush_streaming'] = (outage, 'flush_streaming=yes')
jobs['outage, one thread per store'] = (lambda _: outage('', 'new_thread_per_category=no\n'), None)
jobs['network status'] = (lambda _: status(), None)
def job(name, f, *args): jobs[name] = (lambda _: f(*args), None)
CASES['chunks and simple files'] = (
    store('category=c\nfile_path=ROOT/c\nbase_filename=x\nchunk_size=50\n' + FILE) + store('category=t\ntype=thriftfile\nfile_path=ROOT/t\nbase_filename=t\nchunk_size=50')
    + store('category=s\ntype=thriftfile\nuse_simple_file=1\nfile_path=ROOT/s\nbase_filename=t'),
    [[(c, bytes([65 + i]) * (i * 7 % 60 + 1)) for c in 'cts' for i in range(20)]])
for how, number in ('key_range', 100), ('key_modulo', 7), ('key_hash', 7), ('context_log', 7):
    odd = [b'\0:n', b'5\0x:n', b'+5:n', b'\t9:n', b'-0:n', b'--5:n', b'9223372036854775807:n', b'18446744073709551615:n', b'10000000000000000000:n', b'4294967296:n']
    odd += [b'a\1b\1c\1' + n + b'\1:' for n in (b'', b'0', b'+7', b'-7', b' 7', b'x', b'\0', b'4294967296', b'4294967297', b'10000000000000000001', b'99999999999999999999')] + [b'a\1b\1c\1', b'a\1b\1c\1' + b'5']
    CASES[f'bucket arithmetic, {how}'] = store(f'category=b\ntype=bucket\nbucket_type={how}\nnum_buckets={number}\nbucket_range=100\nbucket_subdir=n\n<bucket>\nfile_path=ROOT\nbase_filename=x\n{FILE}</bucket>'), [[('b', m) for m in [b'%d:n' % n for n in range(100)] + odd]]
    jobs[f'bucket arithmetic, {how}'] = (simple, f'bucket arithmetic, {how}')
# The original drops events larger than a chunk without counting them.
job('chunks and simple files', lambda: simple('chunks and simple files', extra={'t:lost': 4, 'scribe_overall:lost': 4}))
job('max_msg_per_second', rate); job('max_queue_size', queue_limit)
for value in ('yes', 'no'): job(f'network without buffer, must_succeed={value}', direct, value)
job('one of three buckets down', dead_bucket)
job('replay_buffer=no, file', no_replay, 'type=file\nfile_path=ROOT\nbase_filename=x\nadd_newlines=1\n'); job('replay_buffer=no, null', no_replay, 'type=null\n')
job('service_list with a dead member', upstreams, 'service_list=127.0.0.1:{dead} 127.0.0.1:{live}\nlist_default_port=1\n')
job('list_default_port, connection pool', upstreams, 'service_list=127.0.0.1\nlist_default_port={live}\nuse_conn_pool=yes\n')
job('remote_host, connection pool', upstreams, 'remote_host=127.0.0.1\nremote_port={live}\nuse_conn_pool=yes\n')
job('bucket updater', updater); job('adaptive_backoff', backoff); job('reinitialize under load', reload); job('reinitialize, counters', counters_after_reload)
job('flush_streaming, idle queue', pressure, False); job('flush_streaming, busy queue', pressure, True)
job('hourly rotation', calendar, 'rotate_period=hourly\nrotate_minute=20\n', [(0, 10, 5), (0, 11, 5), (0, 11, 25), (0, 11, 50), (0, 13, 30), (1, 0, 5), (1, 0, 30)])
job('daily rotation', calendar, 'rotate_period=daily\nrotate_hour=1\nrotate_minute=15\n', [(0, 10, 5), (0, 23, 50), (1, 0, 30), (1, 2, 5), (1, 2, 20), (3, 1, 16)])
job('rotation by duration', calendar, 'rotate_period=2h\n', [(0, 10, 0), (0, 11, 30), (0, 12, 10), (1, 0, 10)])
SEED = int(sys.argv[4]) if len(sys.argv) > 4 else 1
for seed in range(SEED, SEED + (int(sys.argv[3]) if len(sys.argv) > 3 else 20)): job(f'random configuration {seed}', randomized, seed)
jobs['batching'] = (lambda _: batching(), None)
failed = 0
with concurrent.futures.ThreadPoolExecutor(16) as pool:
    futures = {name: pool.submit(f, arg) for name, (f, arg) in jobs.items()}
    for name, future in futures.items():
        try: problems = future.result()
        except Exception as e: problems = [f'{type(e).__name__}: {e}']
        if problems or not name.startswith('random'): print('same     ' if not problems else 'DIFFERENT', name)
        for problem in problems: print('   ', problem)
        failed += bool(problems)
print(f'{len(jobs) - failed} of {len(jobs)} scenarios identical'); sys.exit(bool(failed))
