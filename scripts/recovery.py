"""Restart the test server after an explicit client synchronization marker."""
import pathlib, subprocess, sys, time, threading, queue, os, signal
root=pathlib.Path(__file__).resolve().parent.parent
server_exe=pathlib.Path(sys.argv[1]).resolve()
client_exe=root/'_build/native/debug/build/cmd/recovery'/'recovery.exe'
server=client=None
log=open(root/'.tools/recovery-server.log','w')
def start(password):
    flags = subprocess.CREATE_NEW_PROCESS_GROUP if os.name == "nt" else 0
    config=root/'.tools/recovery.local.conf'
    config.write_text('listen: "127.0.0.1:14225"\njetstream { store_dir: ".test-data/recovery-js" }\nauthorization { users: [{ user: "recovery-user", password: "'+password+'" }] }\n',encoding='utf-8')
    p=subprocess.Popen([str(server_exe),'-c',str(config)],stdout=log,stderr=log,cwd=root,creationflags=flags)
    time.sleep(.3)
    if p.poll() is not None: raise RuntimeError('Recovery test port unavailable')
    return p
try:
    server=start('synthetic-before-restart')
    client=subprocess.Popen([str(client_exe)],cwd=root,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
    lines=queue.Queue()
    def read_lines():
        for line in client.stderr: lines.put(line)
    reader=threading.Thread(target=read_lines,daemon=True);reader.start()
    deadline=time.monotonic()+30
    while client.poll() is None:
        if time.monotonic()>deadline: raise TimeoutError('Recovery test exceeded 30 seconds')
        try: line=lines.get(timeout=.1)
        except queue.Empty: continue
        print(line,end='',flush=True)
        if line.strip()=='RESTART':
            if os.name == "nt":
                try:
                    server.send_signal(signal.CTRL_BREAK_EVENT)
                except OSError:
                    server.terminate()
            else:
                server.terminate()
            server.wait(timeout=5)
            time.sleep(1.5)
            server=start('synthetic-after-restart')
    reader.join(timeout=2)
    while not lines.empty(): print(lines.get(),end='')
    print(client.stdout.read(),end='')
    if client.returncode: raise RuntimeError(f'Recovery test exited {client.returncode}')
finally:
    if client and client.poll() is None: client.kill();client.wait()
    if server and server.poll() is None: server.terminate();server.wait(timeout=5)
    log.close()
