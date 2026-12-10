"""Run real-server, authentication, fault, CLI and independent-client tests."""
from pathlib import Path
import argparse, asyncio, contextlib, json, os, subprocess, sys, time, uuid
sys.dont_write_bytecode = True
from client_faults import check_buffer, check_flush

root=Path(__file__).resolve().parent.parent
os.chdir(root)
parser=argparse.ArgumentParser();parser.add_argument('--server');args=parser.parse_args()
ext='.exe' if os.name=='nt' else ''
server=Path(args.server).resolve() if args.server else next((root/'.tools/nats-server').rglob('nats-server'+ext))
(root/'.tools').mkdir(exist_ok=True);(root/'.test-data').mkdir(exist_ok=True)
def run(*command, timeout=90):
    subprocess.run([str(x) for x in command],check=True,timeout=timeout,cwd=root)
def executable(package):
    # Moon's native backend uses .exe on Linux as well as Windows.
    return root/'_build/native/debug/build/cmd'/package/(package+'.exe')
@contextlib.contextmanager
def serving(name, config):
    path=root/'.tools'/(name+'.local.conf');path.write_text(config,encoding='utf-8')
    with open(root/'.tools'/(name+'.log'),'w') as log:
        process=subprocess.Popen([str(server),'-c',str(path)],stdout=log,stderr=log,cwd=root)
        try:
            time.sleep(.4)
            if process.poll() is not None: raise RuntimeError('Test server failed: '+name)
            yield process
        finally:
            if process.poll() is None: process.terminate();process.wait(timeout=5)
for package in ['integration','oracle','recovery','auth_integration','moonnats','ws_integration','extended_integration','fault_integration','benchmark','pull_integration','object_upload_integration']:
    run('moon','build','cmd/'+package,'--target','native')
run('moon','build','cmd/ws_integration','--target','js')
run('moon','build','cmd/integration','--target','js')
run('moon','build','cmd/extended_integration','--target','js')
run('moon','build','cmd/pull_integration','--target','js')
run('moon','build','cmd/object_upload_integration','--target','js')
test_store = root / '.test-data' / ('integration-' + uuid.uuid4().hex)
config='listen: "127.0.0.1:14222"\njetstream { store_dir: '+json.dumps(test_store.as_posix(), ensure_ascii=False)+' }\nwebsocket { listen: "127.0.0.1:18080", no_tls: true }\n'
with serving('test',config):
    run(executable('integration'))
    run(executable('extended_integration'))
    run(executable('object_upload_integration'))
    run(sys.executable,'scripts/object_upload_faults.py',executable('object_upload_integration'))
    run(sys.executable,'scripts/object_upload_faults.py','node',root/'_build/js/debug/build/cmd/object_upload_integration/object_upload_integration.js')
    run(sys.executable,'scripts/fault_proxy.py')
    run(sys.executable,'scripts/jetstream_faults.py',executable('fault_integration'))
    run(sys.executable,'scripts/pull_order.py',executable('pull_integration'))
    run(sys.executable,'scripts/pull_order.py','node',root/'_build/js/debug/build/cmd/pull_integration/pull_integration.js')
    run(sys.executable,'scripts/worker_benchmark.py','--current-only','--repetitions','1')
    # JavaScript uses the browser-standard WebSocket transport.
    os.environ['MOONNATS_TEST_URL']='ws://127.0.0.1:18080'
    run('node',root/'_build/js/debug/build/cmd/integration/integration.js')
    run('node',root/'_build/js/debug/build/cmd/extended_integration/extended_integration.js')
    run('node',root/'_build/js/debug/build/cmd/object_upload_integration/object_upload_integration.js')
    del os.environ['MOONNATS_TEST_URL']
    run(executable('ws_integration'))
    run('node',root/'_build/js/debug/build/cmd/ws_integration/ws_integration.js')
    run(sys.executable,'scripts/micro_oracle.py')
    run(sys.executable,'scripts/cli_checks.py')
    run(executable('benchmark'))
    run(sys.executable,'scripts/package_smoke.py')
    run(sys.executable,'scripts/distribution_test.py',timeout=240)
    run(executable('oracle'));run(sys.executable,'scripts/oracle.py');run(executable('oracle'),'--verify')
    os.environ['MOONNATS_URL']='nats://127.0.0.1:14222'
    for example in ['pubsub','request_reply','tasks','micro','workers','reliable_tasks','object_release']:
        run('moon','run','examples/'+example,'--target','native')
    env={**os.environ}
    del os.environ['MOONNATS_URL']
    result=subprocess.run([str(executable('moonnats')),'info'],env=env,capture_output=True,text=True,check=True,timeout=10)
    assert 'server_id' in result.stdout
    result=subprocess.run([str(executable('moonnats')),'metrics'],env=env,capture_output=True,text=True,check=True,timeout=10)
    assert 'moonnats_requests_total' in result.stdout
    version = next(line.split('"')[1] for line in (root/'moon.mod').read_text().splitlines() if line.startswith('version ='))
    result=subprocess.run([str(executable('moonnats')),'--version'],capture_output=True,text=True,check=True,timeout=10)
    assert result.stdout.strip() == version
    result=subprocess.run([str(executable('moonnats')),'request','no.responder','hello'],env=env,capture_output=True,text=True,timeout=10)
    assert result.returncode==1 and 'error' in result.stderr
    print('CLI: info, nonzero error status and clean stderr PASS')
run(sys.executable,'scripts/recovery.py',server)
permissions = '''
listen: "127.0.0.1:14232"
max_sub_tokens: 2
authorization {
  users: [{
    user: "test-permissions"
    password: "synthetic-test-password"
    permissions: {
      publish: { allow: ["permission.allowed", "permission.jobs"] }
      subscribe: { allow: ["permission.allowed", "permission.jobs workers", "permission.too.long workers"] }
    }
  }]
}
'''
fault_client = executable('fault_integration')
with serving('permissions', permissions):
    run(fault_client, '--permissions')
with (
    serving('buffer-primary', 'listen: "127.0.0.1:14233"\nmax_payload: 1024') as primary,
    serving('buffer-backup', 'listen: "127.0.0.1:14234"\nmax_payload: 64\nno_header_support: true'),
):
    asyncio.run(check_buffer(fault_client, primary))
asyncio.run(check_flush(fault_client, os.environ))
public=subprocess.check_output([str(executable('auth_integration')),'--public'],text=True).strip()
with open(root/'.tools/certificate.log','w') as cert_log:
    subprocess.run(['openssl','req','-x509','-newkey','rsa:2048','-nodes','-keyout','.test-data/key.pem','-out','.test-data/cert.pem','-days','2','-subj','/CN=localhost','-addext','subjectAltName=DNS:localhost'],stdout=cert_log,stderr=cert_log,check=True,timeout=30)
auth='listen: "127.0.0.1:14223"\ntls { cert_file: ".test-data/cert.pem", key_file: ".test-data/key.pem" }\nauthorization { users: [{user: "test-user", password: "synthetic-test-password"}, {nkey: "'+public+'"}] }'
run('node','scripts/generate_jwt.cjs')
with serving('tls-first',auth.replace('14223','14228').replace('tls {','tls { handshake_first: true,')),serving('jwt',(root/'.tools/jwt.local.conf').read_text()),serving('auth',auth),serving('token','listen: "127.0.0.1:14224"\nauthorization { token: "synthetic-test-token" }'):
    run(executable('auth_integration'))
    env={**os.environ,'MOONNATS_URL':'nats://127.0.0.1:14227','MOONNATS_CREDS':'.test-data/user.creds'}
    result=subprocess.run([str(executable('moonnats')),'info'],env=env,capture_output=True,text=True,check=True,timeout=10)
    assert 'server_id' in result.stdout
run(sys.executable,'scripts/tls_policy.py',server)
print('All real-server integration suites passed')
