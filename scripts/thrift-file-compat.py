"""Write a Rust ThriftFile and verify binary bytes with Apache C++ TFileTransport."""
import pathlib, socket, subprocess, tempfile, time, sys
from thrift.protocol import TBinaryProtocol
from thrift.transport import TSocket, TTransport
from thrift.Thrift import TType, TMessageType

def port():
    with socket.socket() as sock:
        sock.bind(('127.0.0.1',0)); return sock.getsockname()[1]

reader=pathlib.Path(sys.argv[1]).resolve()
binary=pathlib.Path(sys.argv[2] if len(sys.argv)>2 else 'target/debug/scribe-rs').resolve()
with tempfile.TemporaryDirectory(prefix='scribe-cpp-') as directory:
    root=pathlib.Path(directory); thrift,grpc,metrics=port(),port(),port()
    config=root/'scribe.conf'
    config.write_text(f'''port={thrift}
grpc_listen_addr=127.0.0.1:{grpc}
metrics_addr=127.0.0.1:{metrics}
buffer_dir={root}/journal
ack_mode=durable
<store>
category=test
type=thriftfile
file_path={root}/events
base_filename=event
chunk_size=16
</store>
''')
    server=subprocess.Popen([str(binary),'--config',str(config)],stdout=subprocess.DEVNULL,stderr=subprocess.PIPE)
    try:
        for _ in range(100):
            if server.poll() is not None: raise RuntimeError(server.stderr.read().decode())
            try:
                transport=TTransport.TFramedTransport(TSocket.TSocket('127.0.0.1',thrift));transport.open();break
            except TTransport.TTransportException:time.sleep(.05)
        protocol=TBinaryProtocol.TBinaryProtocol(transport)
        payloads=[b'abcdef',b'\xff\x00ijkl',b'last']
        protocol.writeMessageBegin('Log',TMessageType.CALL,1);protocol.writeStructBegin('args');protocol.writeFieldBegin('messages',TType.LIST,1);protocol.writeListBegin(TType.STRUCT,len(payloads))
        for payload in payloads:
            protocol.writeStructBegin('LogEntry');protocol.writeFieldBegin('category',TType.STRING,1);protocol.writeString('test');protocol.writeFieldEnd();protocol.writeFieldBegin('message',TType.STRING,2);protocol.writeBinary(payload);protocol.writeFieldEnd();protocol.writeFieldStop();protocol.writeStructEnd()
        protocol.writeListEnd();protocol.writeFieldEnd();protocol.writeFieldStop();protocol.writeStructEnd();protocol.writeMessageEnd();transport.flush()
        protocol.readMessageBegin();protocol.readStructBegin();assert protocol.readFieldBegin()[1]==TType.I32;assert protocol.readI32()==0;transport.close()
        expected=b''.join(payloads)
        result=subprocess.run([str(reader),str(root/'events/event_00000'),'16',str(len(expected))],check=True,stdout=subprocess.PIPE,timeout=5)
        assert result.stdout==expected,result.stdout
    finally:
        server.terminate()
        try:server.wait(timeout=10)
        except subprocess.TimeoutExpired:server.kill();server.wait()
print('Apache C++ TFileTransport reads Rust binary events and chunk padding: OK')
