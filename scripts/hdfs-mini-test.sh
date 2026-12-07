#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
mvn -q -f tests/hdfs-mini/pom.xml compile dependency:build-classpath -Dmdep.outputFile=classpath.txt
python3 - <<'PY'
import os, pathlib, subprocess, tempfile, time
root = pathlib.Path('tests/hdfs-mini').resolve()
classpath = str(root / 'target/classes') + ':' + (root / 'classpath.txt').read_text().strip()
with tempfile.TemporaryDirectory(prefix='scribe-hdfs-') as directory:
    work = pathlib.Path(directory)
    endpoint_file = work / 'endpoints'
    with (work / 'cluster.log').open('w+') as log:
        cluster = subprocess.Popen(['java', '-Xmx768m', '--add-opens=java.base/java.lang=ALL-UNNAMED', '--add-opens=java.base/java.nio=ALL-UNNAMED', '-cp', classpath, 'HdfsMini', str(work / 'cluster'), str(endpoint_file)], stdout=log, stderr=log)
        try:
            for _ in range(600):
                if endpoint_file.exists():
                    break
                if cluster.poll() is not None:
                    log.seek(0)
                    raise RuntimeError(log.read())
                time.sleep(0.1)
            else:
                raise RuntimeError('MiniDFSCluster readiness timeout')
            env = dict(os.environ, SCRIBE_HDFS_TEST_ENDPOINTS=str(endpoint_file))
            subprocess.run(['cargo', 'test', '--locked', '--features', 'native-hdfs', '--bin', 'scribe-rs', 'hdfs_native_and_webhdfs', '--', '--ignored', '--nocapture'], check=True, env=env)
        finally:
            cluster.terminate()
            try:
                cluster.wait(timeout=30)
            except subprocess.TimeoutExpired:
                cluster.kill()
                cluster.wait()
PY
