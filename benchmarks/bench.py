"""Compares the original scribed with scribe-rs: same client, same legacy configuration.

Usage: bench.py ORIGINAL_SCRIBED SCRIBE_RS LOAD_CLIENT smoke|full [OUTPUT_DIRECTORY]
Build the client first: g++ -std=c++17 -O2 -pthread benchmarks/load.cpp -o load
Linux only. `full` takes about four minutes; keep the machine otherwise idle. Results go to
OUTPUT_DIRECTORY (default: bench-results), whose `work` subdirectory is deleted between runs.
"""
import collections,json,os,pathlib,shutil,signal,socket,statistics as st,subprocess,sys,time
if len(sys.argv) not in (5,6) or sys.argv[4] not in ('smoke','full'): raise SystemExit(__doc__)
ORIGINAL,RUST,LOAD=(str(pathlib.Path(a).resolve()) for a in sys.argv[1:4]); SMOKE=sys.argv[4]=='smoke'
R=pathlib.Path(sys.argv[5] if len(sys.argv)>5 else 'bench-results').resolve(); W=R/'work'
SECS=0.2 if SMOKE else 2; REPS=1 if SMOKE else 3; SIZE=200; PORT=14630
def conf(kind,extra=''):
    s=extra+f'port={PORT}\ngrpc_listen_addr=127.0.0.1:14631\nmetrics_addr=127.0.0.1:14632\nbuffer_dir={W}/buf\n<store>\ncategory=bench\n'
    if kind=='null': return s+'type=null\n</store>\n'
    return s+f'type=file\nfs_type=std\nfile_path={W}/logs\nbase_filename=bench\nadd_newlines=1\nmax_size=100000000000\n'+''+'</store>\n'
SERVERS={'original':([ORIGINAL,'-c'],''),'scribe-rs':([RUST,'-c'],''),'scribe-rs durable':([RUST,'-c'],'ack_mode=durable\n')}
def files(): return [p for p in (W/'logs').glob('bench*') if p.is_file() and not p.is_symlink()]
def lines():
    n=0
    for p in files():
        with open(p,'rb') as f:
            while b:=f.read(1<<22): n+=b.count(b'\n')
    return n
def cpu(pid): f=open(f'/proc/{pid}/stat').read().rsplit(')',1)[1].split(); return (int(f[11])+int(f[12]))/os.sysconf('SC_CLK_TCK')
def rss(pid): return next(int(l.split()[1])/1024 for l in open(f'/proc/{pid}/status') if l.startswith('VmHWM'))
def start(name,kind):
    shutil.rmtree(W,ignore_errors=True); (W/'logs').mkdir(parents=True); (W/'buf').mkdir()
    cmd,sync=SERVERS[name]; (W/'c.conf').write_text(conf(kind,sync))
    p=subprocess.Popen(cmd+[str(W/'c.conf')],stdout=open(W/'out','w'),stderr=subprocess.STDOUT,cwd=W)
    for _ in range(200):
        try: socket.create_connection(('127.0.0.1',PORT),1).close(); return p
        except OSError: time.sleep(.02)
    p.kill(); raise SystemExit(name+' did not start: '+(W/'out').read_text()[-2000:])
def client(conns,batch,secs): return [LOAD,str(PORT),str(conns),str(batch),str(SIZE),str(secs)]
def one(name,kind,conns,batch):
    p=start(name,kind)
    try:
        c0,t0=cpu(p.pid),time.time(); r=json.loads(subprocess.check_output(client(conns,batch,SECS)))
        want=r['acked']*(SIZE+1); drained=None
        while kind=='file' and time.time()-t0<SECS+30:
            if sum(f.stat().st_size for f in files())>=want: drained=time.time()-t0; break
            time.sleep(.01)
        r.update(rate=r['acked']/r['secs'],cpu_us=(cpu(p.pid)-c0)/max(r['acked'],1)*1e6,rss=rss(p.pid),drain=drained)
        if kind=='file': r['stored']=lines()
        return r
    finally: p.kill(); p.wait(); shutil.rmtree(W,ignore_errors=True); os.sync()
def crash(name,conns=4,batch=10):
    p=start(name,'file')
    try:
        c=subprocess.Popen(client(conns,batch,20),stdout=subprocess.PIPE); time.sleep(SECS+.537); p.send_signal(signal.SIGKILL); p.wait()
        r=json.loads(c.communicate()[0]); seen=collections.defaultdict(set)
        for f in files():
            for l in open(f,'rb'):
                if len(l)==SIZE+1: seen[int(l[:3])].add(int(l[4:16]))
        lost=sum(last-sum(1 for x in seen[i] if x<=last) for i,last in enumerate(r['last']))
        return r['acked'],lost
    finally:
        if p.poll() is None: p.kill(); p.wait()
        shutil.rmtree(W,ignore_errors=True); os.sync()
cases=[(k,b,c) for k in('null','file') for b in((1,100) if SMOKE else (1,100,1000)) for c in((1,) if SMOKE else (1,16))]
out=[]
for rep in range(REPS):
    for kind,batch,conns in cases:
        names=[n for n in SERVERS if kind=='file' or n!='scribe-rs durable']
        for name in names[rep%len(names):]+names[:rep%len(names)]:
            r=one(name,kind,conns,batch); r.update(name=name,kind=kind,batch=batch,conns=conns,rep=rep); out.append(r)
            if SMOKE: print('%-18s %-4s batch=%-4d ok=%s stored_all=%s broken=%d'%(name,kind,batch,r['acked']>0,kind=='null' or r['stored']>=r['acked'],r['broken']))
            else: print('.',end='',flush=True)
    for name in SERVERS:
        a,l=crash(name); out.append(dict(name=name,kind='crash',acked=a,lost=l))
        if SMOKE: print('%-18s crash scenario works, acked>0=%s'%(name,a>0))
if not SMOKE:
    (R/'results.json').write_text(json.dumps(out)); print()
    for kind,batch,conns in cases:
        for n in SERVERS:
            g=[r for r in out if r['name']==n and r['kind']==kind and r.get('batch')==batch and r.get('conns')==conns]
            if g:
                m=lambda k: st.median(r[k] for r in g if r[k] is not None) if any(r[k] is not None for r in g) else float('nan')
                print('%-4s b=%-4d c=%-2d %-18s %9.0f msg/s [%.0f-%.0f] p50 %.3f p99 %.3f ms cpu %.2f us/msg rss %.0fMB drain %.2fs rej %d short %d'%(kind,batch,conns,n,m('rate'),min(r['rate'] for r in g),max(r['rate'] for r in g),m('p50'),m('p99'),m('cpu_us'),m('rss'),m('drain'),sum(r['rejected'] for r in g),sum(max(0,r['acked']-r.get('stored',r['acked'])) for r in g)))
    for n in SERVERS: print('crash %-18s'%n,[(r['acked'],r['lost']) for r in out if r['name']==n and r['kind']=='crash'],'(acked, lost)')
