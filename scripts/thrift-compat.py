"""Interoperability against the official Apache Thrift Python protocol/transport."""
import pathlib, socket, subprocess, tempfile, time, sys
from thrift.protocol import TBinaryProtocol
from thrift.transport import TSocket, TTransport
from thrift.Thrift import TType, TMessageType

def port():
    with socket.socket() as s:
        s.bind(('127.0.0.1', 0))
        return s.getsockname()[1]

def call(p, name, args=None, oneway=False):
    p.writeMessageBegin(name, TMessageType.ONEWAY if oneway else TMessageType.CALL, 1)
    p.writeStructBegin(name + '_args')
    if args: args(p)
    p.writeFieldStop(); p.writeStructEnd(); p.writeMessageEnd(); p.trans.flush()
    if oneway: return None
    method, kind, seq = p.readMessageBegin()
    assert (method, kind, seq) == (name, TMessageType.REPLY, 1), (method, kind, seq)
    p.readStructBegin(); _, typ, field = p.readFieldBegin()
    assert field == 0
    if typ == TType.STRING: value = p.readString()
    elif typ == TType.I32: value = p.readI32()
    elif typ == TType.I64: value = p.readI64()
    elif typ == TType.MAP:
        kt, vt, count = p.readMapBegin(); value = {}
        for _ in range(count):
            key = p.readString()
            value[key] = p.readI64() if vt == TType.I64 else p.readString()
        p.readMapEnd()
    else: raise AssertionError(typ)
    p.readFieldEnd(); assert p.readFieldBegin()[1] == TType.STOP
    p.readStructEnd(); p.readMessageEnd()
    return value

def log_args(p, payload=b'from-official-thrift'):
    p.writeFieldBegin('messages', TType.LIST, 1); p.writeListBegin(TType.STRUCT, 1)
    p.writeStructBegin('LogEntry')
    p.writeFieldBegin('category', TType.STRING, 1); p.writeString('compat'); p.writeFieldEnd()
    p.writeFieldBegin('message', TType.STRING, 2); p.writeBinary(payload); p.writeFieldEnd()
    p.writeFieldStop(); p.writeStructEnd(); p.writeListEnd(); p.writeFieldEnd()

def stored(expected):
    # The original acknowledges from memory; max_write_interval (1 s) bounds the delay.
    file = root / 'logs/compat/compat_00000'
    for _ in range(100):
        if file.exists() and file.read_bytes() == expected: return
        time.sleep(0.05)
    raise AssertionError(file.read_bytes() if file.exists() else 'missing')

binary = pathlib.Path(sys.argv[1] if len(sys.argv) > 1 else 'target/debug/scribe-rs').resolve()
with tempfile.TemporaryDirectory(prefix='scribe-thrift-') as temp:
    root = pathlib.Path(temp); grpc, metrics, thrift = port(), port(), port()
    config = root / 'scribe.conf'
    config.write_text(f'''port={thrift}
grpc_listen_addr=127.0.0.1:{grpc}
metrics_addr=127.0.0.1:{metrics}
buffer_dir={root}/journal
<store>
category=default
type=file
file_path={root}/logs
add_newlines=1
</store>
''')
    with (root / 'server.log').open('w+') as output:
        server = subprocess.Popen([str(binary), '--config', str(config)], stdout=output, stderr=output)
        try:
            for _ in range(200):
                if server.poll() is not None:
                    output.seek(0); raise RuntimeError(output.read())
                try:
                    transport = TTransport.TFramedTransport(TSocket.TSocket('127.0.0.1', thrift)); transport.open(); break
                except TTransport.TTransportException: time.sleep(0.05)
            else: raise RuntimeError('readiness timeout')
            p = TBinaryProtocol.TBinaryProtocol(transport)
            assert call(p, 'getName') == 'Scribe'
            assert call(p, 'getStatus') == 2
            assert call(TBinaryProtocol.TBinaryProtocol(transport, strictWrite=False), 'getName') == 'Scribe'
            assert call(p, 'Log', log_args) == 0
            assert call(p, 'getCounters')['received good'] == 1
            stored(b'from-official-thrift\n')
            assert call(p, 'Log', lambda p: log_args(p, b'\xff\x00binary')) == 0
            stored(b'from-official-thrift\n\xff\x00binary\n')
            call(p, 'reinitialize', oneway=True)
            assert call(p, 'getStatus') == 2
            # Still queued in memory: a graceful shutdown must write it.
            assert call(p, 'Log', lambda p: log_args(p, b'last')) == 0
            call(p, 'shutdown', oneway=True)
            transport.close()
            assert server.wait(timeout=10) == 0
            stored(b'from-official-thrift\n\xff\x00binary\nlast\n')
        finally:
            if server.poll() is None:
                server.terminate()
                try: server.wait(timeout=10)
                except subprocess.TimeoutExpired: server.kill(); server.wait()
print('official Python Thrift + legacy config + fb303 + reload/shutdown: OK')
