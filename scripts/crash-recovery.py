"""SIGKILL recovery of acknowledged entries in original Scribe secondary files."""
import pathlib,socket,subprocess,tempfile,time,sys
from thrift.protocol import TBinaryProtocol
from thrift.transport import TSocket,TTransport
from thrift.Thrift import TType,TMessageType

def port():
    with socket.socket() as s:s.bind(('127.0.0.1',0));return s.getsockname()[1]
def wait_port(server,port):
    for _ in range(200):
        if server.poll() is not None:raise RuntimeError(server.stderr.read().decode())
        try:
            with socket.create_connection(('127.0.0.1',port),timeout=.1):return
        except OSError:time.sleep(.05)
    raise RuntimeError('readiness timeout')
def send(port,payload):
    t=TTransport.TFramedTransport(TSocket.TSocket('127.0.0.1',port));t.open();p=TBinaryProtocol.TBinaryProtocol(t)
    p.writeMessageBegin('Log',TMessageType.CALL,1);p.writeStructBegin('args');p.writeFieldBegin('messages',TType.LIST,1);p.writeListBegin(TType.STRUCT,1);p.writeStructBegin('LogEntry')
    p.writeFieldBegin('category',TType.STRING,1);p.writeString('access');p.writeFieldEnd();p.writeFieldBegin('message',TType.STRING,2);p.writeBinary(payload);p.writeFieldEnd();p.writeFieldStop();p.writeStructEnd();p.writeListEnd();p.writeFieldEnd();p.writeFieldStop();p.writeStructEnd();p.writeMessageEnd();t.flush()
    p.readMessageBegin();p.readStructBegin();p.readFieldBegin();assert p.readI32()==0;t.close()
binary=pathlib.Path(sys.argv[1] if len(sys.argv)>1 else 'target/debug/scribe-rs').resolve()
with tempfile.TemporaryDirectory(prefix='scribe-crash-') as directory:
    root=pathlib.Path(directory);thrift,grpc,metrics,upstream=port(),port(),port(),port()
    config=root/'scribe.conf'
    def write(primary):
        config.write_text(f'''port={thrift}
grpc_listen_addr=127.0.0.1:{grpc}
metrics_addr=127.0.0.1:{metrics}
buffer_dir={root}/journal
check_interval=1
ack_mode=durable
new_thread_per_category=no
<store>
category=access
type=buffer
retry_interval=0
retry_interval_range=0
<primary>
{primary}
</primary>
<secondary>
type=file
file_path={root}/secondary
base_filename=access
max_size=16
</secondary>
</store>
''')
    write(f'type=network\nremote_host=127.0.0.1\nremote_port={upstream}')
    server=subprocess.Popen([str(binary),'--config',str(config)],stdout=subprocess.DEVNULL,stderr=subprocess.PIPE)
    try:
        wait_port(server,thrift);payload=b'\xff\x00acknowledged-before-SIGKILL';send(thrift,payload)
        assert (root/'secondary/access_00000').exists()
        server.kill();server.wait(timeout=5)
        write(f'type=file\nfile_path={root}/output\nbase_filename=access\nadd_newlines=1')
        server=subprocess.Popen([str(binary),'--config',str(config)],stdout=subprocess.DEVNULL,stderr=subprocess.PIPE)
        wait_port(server,thrift)
        for _ in range(200):
            file=root/'output/access_00000'
            if file.exists() and file.read_bytes()==payload+b'\n':break
            time.sleep(.05)
        else:raise RuntimeError('acknowledged secondary data not recovered')
        server.terminate();assert server.wait(timeout=10)==0
    finally:
        if server.poll() is None:server.kill();server.wait()
print('SIGKILL + original secondary recovery: OK (does not simulate power loss)')
