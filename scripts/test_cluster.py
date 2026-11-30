"""Run load and failover acceptance against three real, replicated NATS nodes."""
import argparse
import asyncio
from contextlib import ExitStack
import json
import gzip
import os
from pathlib import Path
import signal
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import traceback
import urllib.request
import uuid

import nats
from nats.js.api import ConsumerConfig, KeyValueConfig
from cluster_faults import lost_ack_confirmation


ROOT = Path(__file__).resolve().parent.parent
STREAM = "MOON_CLUSTER_JOBS"
DURABLE = "workers"
ELECTION_JOBS = 24
CLIENT = ROOT / "_build/native/debug/build/cmd/cluster_integration/cluster_integration.exe"
HTTP = urllib.request.build_opener(urllib.request.ProxyHandler({}))
EVIDENCE = None


def record(event, **data):
    entry = {"event": event, "monotonic_s": time.monotonic(), **data}
    if EVIDENCE is not None:
        with EVIDENCE.open("a", encoding="utf-8") as output:
            output.write(json.dumps(entry) + "\n")
    print(json.dumps(entry), flush=True)


async def stage(name, budget_s, operation):
    start = time.monotonic()
    record("harness-phase-start", phase=name, budget_s=budget_s)
    try:
        result = await operation
    except BaseException as error:
        record("harness-phase-error", phase=name, budget_s=budget_s,
               elapsed_s=time.monotonic()-start, error=type(error).__name__)
        raise
    record("harness-phase-done", phase=name, elapsed_s=time.monotonic()-start)
    return result


async def server_progress(nodes, event):
    for node in nodes:
        if node.process is None or node.process.poll() is not None:
            continue
        connection = None
        try:
            connection = await connect_oracle(node)
            js = connection.jetstream(timeout=0.5)
            stream = await js.stream_info(STREAM)
            consumer = await js.consumer_info(STREAM, DURABLE)
            record(event, node=node.name,
                   stream_leader=stream.cluster.leader if stream.cluster else None,
                   consumer_leader=consumer.cluster.leader if consumer.cluster else None,
                   messages=stream.state.messages, last_seq=stream.state.last_seq,
                   pending=consumer.num_pending, ack_pending=consumer.num_ack_pending,
                   waiting=consumer.num_waiting, delivered=consumer.delivered.consumer_seq,
                   ack_floor=consumer.ack_floor.stream_seq)
            return
        except (nats.errors.Error, OSError, TimeoutError) as error:
            record(event, node=node.name, probe_error=type(error).__name__)
        finally:
            if connection is not None:
                await connection.close()


def allocate_ports():
    with ExitStack() as stack:
        sockets = [stack.enter_context(socket.socket()) for _ in range(9)]
        for listener in sockets:
            listener.bind(("127.0.0.1", 0))
        return [listener.getsockname()[1] for listener in sockets]


class Node:
    def __init__(self, name, ports, directory, server, trace=False):
        self.name = name
        self.client_port, self.route_port, self.monitor_port = ports
        self.url = f"nats://127.0.0.1:{self.client_port}"
        self.config = directory / f"{name}.conf"
        self.log = directory / f"{name}.log"
        self.store = directory / name
        self.server = server
        self.process = None
        self.trace = trace

    def configure(self, peers):
        routes = [f"nats-route://127.0.0.1:{peer.route_port}" for peer in peers if peer is not self]
        self.config.write_text(
            f'server_name: "{self.name}"\n'
            f'listen: "127.0.0.1:{self.client_port}"\n'
            f'http: "127.0.0.1:{self.monitor_port}"\n'
            f'debug: {str(self.trace).lower()}\ntrace: {str(self.trace).lower()}\n'
            f'jetstream {{ store_dir: {json.dumps(self.store.as_posix(), ensure_ascii=False)} }}\n'
            f'cluster {{ name: "MoonNATS_TEST", listen: "127.0.0.1:{self.route_port}", '
            f'routes: {json.dumps(routes)} }}\n', encoding="utf-8")

    def start(self):
        record("node-start", node=self.name)
        flags = subprocess.CREATE_NEW_PROCESS_GROUP if os.name == "nt" else 0
        with self.log.open("ab") as output:
            self.process = subprocess.Popen([str(self.server), "-c", str(self.config)],
                                            cwd=ROOT, stdout=output, stderr=output,
                                            creationflags=flags)

    async def stop(self, *, crash=False):
        if self.process is None or self.process.poll() is not None:
            return
        record("node-stop", node=self.name, crash=crash)
        if crash:
            self.process.kill()
        elif os.name == "nt":
            try:
                self.process.send_signal(signal.CTRL_BREAK_EVENT)
            except OSError:
                self.process.terminate()
        else:
            self.process.terminate()
        try:
            await asyncio.to_thread(self.process.wait, 8)
        except subprocess.TimeoutExpired:
            self.process.kill()
            await asyncio.to_thread(self.process.wait, 5)
            raise

    def monitor(self, endpoint):
        with HTTP.open(f"http://127.0.0.1:{self.monitor_port}/{endpoint}", timeout=1) as reply:
            return json.load(reply)


async def wait_routes(nodes):
    async with asyncio.timeout(25):
        while True:
            try:
                names = {node.name for node in nodes}
                for node in nodes:
                    if node.process.poll() is not None:
                        raise RuntimeError(f"{node.name} exited before routes became ready")
                routes = await asyncio.gather(*(asyncio.to_thread(node.monitor, "routez") for node in nodes))
                if all(names - {node.name} <= {route["remote_name"] for route in report["routes"]}
                       for node, report in zip(nodes, routes)):
                    status = await asyncio.to_thread(nodes[0].monitor, "jsz")
                    meta = status.get("meta_cluster", {})
                    leader = meta.get("leader")
                    if leader not in names:
                        await asyncio.sleep(0.1)
                        continue
                    leader_node = next(node for node in nodes if node.name == leader)
                    status = await asyncio.to_thread(leader_node.monitor, "jsz")
                    meta = status.get("meta_cluster", {})
                    if meta.get("leader") != leader:
                        continue
                    current = {replica["name"] for replica in meta.get("replicas", [])
                               if replica.get("current") and not replica.get("offline")}
                    if leader in names and names - {leader} <= current:
                        return
            except (OSError, KeyError):
                pass
            await asyncio.sleep(0.1)


async def connect_oracle(node):
    async def ignore_error(_):
        pass

    return await nats.connect(node.url, allow_reconnect=False, connect_timeout=1,
                              max_reconnect_attempts=1, error_cb=ignore_error)


async def wait_replicas(nodes, *, fully_current):
    names = {node.name for node in nodes}
    async with asyncio.timeout(30):
        while True:
            connection = None
            try:
                connection = await connect_oracle(nodes[0])
                js = connection.jetstream(timeout=1)
                stream = await js.stream_info(STREAM)
                consumer = await js.consumer_info(STREAM, DURABLE)
                if all(info.cluster and info.cluster.leader in names and len(info.cluster.replicas or []) == 2
                       for info in (stream, consumer)):
                    if not fully_current or all(peer.current and not peer.offline
                                                for info in (stream, consumer) for peer in info.cluster.replicas):
                        return stream, consumer
            except (nats.errors.Error, OSError, TimeoutError):
                pass
            finally:
                if connection is not None:
                    await connection.close()
            await asyncio.sleep(0.15)


async def run_client(primary, peer, counts, *args, fault=None, kill_worker=False, seed_url=None):
    record("client-start", mode=list(args) or ["load-failover"], budget_s=300)
    env = {**os.environ, "MOONNATS_CLUSTER_PRIMARY": seed_url or primary.url,
           "MOONNATS_CLUSTER_PEER": peer.url, **counts}
    process = await asyncio.create_subprocess_exec(str(CLIENT), *args, cwd=ROOT, env=env,
        stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
    fault_seen = False
    worker_killed = False

    async def observe():
        while True:
            await asyncio.sleep(1)
            await server_progress([primary, peer], "server-progress")

    async def pump(stream):
        nonlocal fault_seen, worker_killed
        while line := await stream.readline():
            line = line.decode(errors="replace").rstrip()
            print(line, flush=True)
            try:
                message = json.loads(line)
            except json.JSONDecodeError:
                message = None
            if isinstance(message, dict):
                record("client", message=message)
            elif line == "TimeoutError":
                record("client-error", error="TimeoutError")
            if line == "RECEIPT_COMMITTED_BEFORE_ACK":
                if not kill_worker or worker_killed:
                    raise RuntimeError("unexpected worker crash marker")
                worker_killed = True
                process.kill()
            if line == "STOP_STREAM_LEADER":
                if fault is None or fault_seen:
                    raise RuntimeError("unexpected leader stop request")
                fault_seen = True
                record("fault-injection-start", node=primary.name)
                async def killed():
                    record("fault-process-stopped", node=primary.name)
                    process.stdin.write(b"fault-injected\n")
                    await process.stdin.drain()
                await fault(killed)
                record("fault-injection-ready", node=primary.name)
                process.stdin.write(b"resume\n")
                await process.stdin.drain()

    try:
        async with asyncio.timeout(300):
            observer = asyncio.create_task(observe())
            try:
                await asyncio.gather(pump(process.stdout), pump(process.stderr))
            finally:
                observer.cancel()
                await asyncio.gather(observer, return_exceptions=True)
            code = await process.wait()
            record("client-exit", mode=list(args) or ["load-failover"], code=code)
            if kill_worker:
                assert worker_killed and code != 0, (worker_killed, code)
            elif code != 0:
                await server_progress([primary, peer], "client-failed-state")
                raise RuntimeError(f"MoonBit cluster client exited with status {code}")
            if fault is not None and not fault_seen:
                raise RuntimeError("stream leader fault was never exercised")
    finally:
        if process.returncode is None:
            process.kill()
            await process.wait()


async def verify_final(nodes, jobs):
    expected = 2 * jobs + 2 + ELECTION_JOBS
    for node in nodes:
        report = await asyncio.to_thread(node.monitor, "jsz?streams=true")
        local = next(stream for account in report["account_details"]
                     for stream in account.get("stream_detail", []) if stream["name"] == STREAM)
        assert local["state"]["messages"] == local["state"]["last_seq"] == expected
        nc = await connect_oracle(node)
        try:
            js = nc.jetstream(timeout=3)
            stream = await js.stream_info(STREAM)
            consumer = await js.consumer_info(STREAM, DURABLE)
            assert stream.config.num_replicas == 3
            assert stream.state.messages == stream.state.last_seq == expected
            assert consumer.num_pending == consumer.num_ack_pending == 0
            assert consumer.ack_floor.stream_seq == expected
            first = (await js.get_msg(STREAM, seq=1)).data
            last_batch = (await js.get_msg(STREAM, seq=expected - 1)).data
            assert len(first) == len(last_batch) == 1024
            assert 0 <= int.from_bytes(first[:4], "big") < jobs
            assert jobs <= int.from_bytes(last_batch[:4], "big") < jobs * 2
            assert first[4:] == last_batch[4:] == bytes(i % 251 for i in range(4, 1024))
            assert (await js.get_msg(STREAM, seq=jobs + 1)).data == b"in-flight"
            election = [(await js.get_msg(STREAM, seq=seq)).data
                        for seq in range(jobs + 2, jobs + 2 + ELECTION_JOBS)]
            assert set(election) == {bytes([i]) for i in range(ELECTION_JOBS)}
            assert (await js.get_msg(STREAM, seq=expected)).data == b"after-roll"
        finally:
            await nc.close()
    print(json.dumps({"phase": "final-oracle", "nodes": len(nodes), "replicas": 3,
                      "stored_messages": expected, "ack_floor": expected,
                      "pending": 0, "ack_pending": 0}), flush=True)
    record("final-assertions", replicas=3, messages=expected, ack_floor=expected,
           pending=0, ack_pending=0)


async def exercise(nodes, core_count, job_count, fault_delay_ms=0, drop_ack_reply=False):
    counts = {"MOONNATS_CLUSTER_CORE_COUNT": str(core_count),
              "MOONNATS_CLUSTER_JOB_COUNT": str(job_count)}
    for node in nodes:
        node.configure(nodes)
        node.start()
    await stage("initial-routes", 25, wait_routes(nodes))
    await run_client(nodes[0], nodes[1], counts, "--prepare")
    initial, _ = await stage("initial-replicas", 30, wait_replicas(nodes, fully_current=True))
    leader = next(node for node in nodes if node.name == initial.cluster.leader)
    survivors = [node for node in nodes if node is not leader]

    async def stop_leader(killed):
        await asyncio.sleep(fault_delay_ms / 1000)
        oracle = await connect_oracle(leader)
        try:
            before = await oracle.jetstream(timeout=2).stream_info(STREAM)
            record("pre-fault-publication", expected=job_count+2, messages=before.state.messages)
            assert before.state.messages == job_count + 2, "election publishes ran before fault injection"
        finally:
            await oracle.close()
        await leader.stop(crash=True)
        await killed()
        await stage("survivor-routes", 25, wait_routes(survivors))
        elected, elected_consumer = await stage(
            "stream-consumer-election", 30, wait_replicas(survivors, fully_current=False))
        record("leaders-elected", stream=elected.cluster.leader,
               consumer=elected_consumer.cluster.leader)
        assert elected.cluster.leader != leader.name
        print(f"stream leader {leader.name} lost, elected {elected.cluster.leader}", flush=True)

    # The MoonBit client receives only the leader as a seed. It must discover
    # at least one survivor through NATS INFO to reconnect after the crash.
    if drop_ack_reply:
        async with lost_ack_confirmation(leader.client_port) as (url, proxy):
            await run_client(leader, survivors[0], counts, fault=stop_leader, seed_url=url)
            assert proxy["dropped"] == 1, "ACK reply fault was not exercised"
            record("ack-confirmation-dropped", count=proxy["dropped"])
    else:
        await run_client(leader, survivors[0], counts, fault=stop_leader)
    leader.start()
    await stage("stream-node-restart-routes", 25, wait_routes(nodes))
    _, consumer = await stage("stream-node-catchup", 30, wait_replicas(nodes, fully_current=True))
    roll = next(node for node in nodes if node.name == consumer.cluster.leader)
    survivors = [node for node in nodes if node is not roll]
    await roll.stop()
    await stage("consumer-roll-routes", 25, wait_routes(survivors))
    _, elected_consumer = await stage(
        "consumer-roll-election", 30, wait_replicas(survivors, fully_current=False))
    assert elected_consumer.cluster.leader != roll.name
    print(f"consumer leader {roll.name} rolled, elected {elected_consumer.cluster.leader}", flush=True)
    await run_client(*survivors, counts, "--after-roll")
    roll.start()
    await stage("consumer-node-restart-routes", 25, wait_routes(nodes))
    await stage("consumer-node-catchup", 30, wait_replicas(nodes, fully_current=True))
    await verify_final(nodes, job_count)
    await verify_worker_crash(nodes)


async def wait_for_placement(create):
    # The metadata log can be current before the placement heartbeat marks a
    # restarted server online. Retry only that explicit, pre-creation rejection.
    async with asyncio.timeout(30):
        while True:
            try:
                return await create()
            except nats.js.errors.BadRequestError as error:
                if error.err_code != 10005:
                    raise
                await asyncio.sleep(0.2)


async def verify_worker_crash(nodes):
    stream = "MN_WORKER_CRASH"
    subject = "moon.worker.crash"
    nc = await connect_oracle(nodes[0])
    try:
        js = nc.jetstream(timeout=5)
        await wait_for_placement(
            lambda: js.add_stream(name=stream, subjects=[subject], num_replicas=3))
        await js.add_consumer(stream, ConsumerConfig(
            durable_name="worker", filter_subject=subject, ack_wait=1, num_replicas=3,
        ))
        receipts = await wait_for_placement(lambda: js.create_key_value(KeyValueConfig(
            bucket=stream, history=4, replicas=3,
        )))
        ack = await js.publish(subject, b"order-42")
        await run_client(nodes[0], nodes[1], {}, "--crash-worker", kill_worker=True)
        assert (await receipts.get("order-42")).value == b"shipped"
        pending = await js.consumer_info(stream, "worker")
        assert pending.ack_floor.stream_seq == 0
        await run_client(nodes[1], nodes[0], {}, "--resume-worker")
        entries = await receipts.history("order-42")
        assert len(entries) == 1 and entries[0].value == b"shipped"
        final = await js.consumer_info(stream, "worker")
        assert final.ack_floor.stream_seq == ack.seq
        assert final.num_pending == final.num_ack_pending == 0
        assert final.delivered.consumer_seq == 2
        print("Worker crash after durable receipt: one business write, two deliveries, confirmed ACK PASS",
              flush=True)
    finally:
        await nc.close()


async def run_round(args, round_number, evidence):
    global EVIDENCE
    EVIDENCE = evidence / f"round-{round_number}.jsonl"
    path = ROOT / ".test-data"
    path.mkdir(exist_ok=True)
    directory = Path(tempfile.mkdtemp(prefix="cluster-", dir=path)).resolve()
    ports = allocate_ports()
    nodes = [Node(f"mn{index+1}", ports[index*3:index*3+3], directory, args.server, args.server_trace)
             for index in range(3)]
    passed = False
    started = time.monotonic()
    record("round-start", round=round_number, core_count=args.core_count,
           jobs_per_phase=args.jobs_per_phase, fault_delay_ms=args.fault_delay_ms,
           drop_ack_reply=args.drop_ack_reply)
    try:
        await exercise(nodes, args.core_count, args.jobs_per_phase, args.fault_delay_ms,
                       args.drop_ack_reply)
        passed = True
        record("round-passed", round=round_number, elapsed_s=time.monotonic()-started)
    except BaseException as error:
        record("round-failed", round=round_number, error=type(error).__name__,
               detail=str(error), elapsed_s=time.monotonic()-started)
        traceback.print_exc()
        await server_progress(nodes, "failure-final-state")
        for node in nodes:
            if node.log.exists():
                print(f"{node.name} log tail:\n{node.log.read_text(encoding='utf-8', errors='replace')[-3000:]}", flush=True)
        raise
    finally:
        await asyncio.gather(*(node.stop() for node in nodes), return_exceptions=True)
        if passed:
            if not directory.is_relative_to(path.resolve()) or not directory.name.startswith("cluster-"):
                raise ValueError("unexpected test cleanup path")
            shutil.rmtree(directory)
        else:
            record("failure-data-retained", directory=directory.name)
            if args.server_trace:
                for node in nodes:
                    if node.log.exists():
                        with node.log.open("rb") as source, gzip.open(
                                evidence / f"round-{round_number}-{node.name}.log.gz", "wb") as target:
                            shutil.copyfileobj(source, target)


async def main(args):
    global EVIDENCE
    evidence = ROOT / ".test-data" / "cluster-evidence" / uuid.uuid4().hex
    evidence.mkdir(parents=True)
    EVIDENCE = evidence / "deadline-probe.jsonl"
    probe = await asyncio.create_subprocess_exec(
        str(CLIENT), "--deadline-probe", stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE)
    try:
        async with asyncio.timeout(5):
            _, error_output = await probe.communicate()
    finally:
        if probe.returncode is None:
            probe.kill()
            await probe.wait()
    events = []
    for line in error_output.decode("utf-8", errors="replace").splitlines():
        try:
            events.append(json.loads(line))
        except json.JSONDecodeError:
            pass
    failures = [event for event in events if event.get("event") == "phase-error"
                and event["data"]["phase"] == "diagnostic-probe"]
    assert probe.returncode != 0 and len(failures) == 1
    assert failures[0]["data"]["budget_ms"] == 10
    assert failures[0]["data"]["elapsed_ms"] >= 10
    record("deadline-probe-passed", diagnostic=failures[0])
    results = []
    for round_number in range(1, args.repetitions + 1):
        try:
            await run_round(args, round_number, evidence)
        except Exception as error:
            results.append({"round": round_number, "passed": False, "error": str(error)})
        else:
            results.append({"round": round_number, "passed": True})
    summary = {"core_count": args.core_count, "jobs_per_phase": args.jobs_per_phase,
               "toolchain": (ROOT / ".moonbit-version").read_text().strip(),
               "fault_delay_ms": args.fault_delay_ms, "drop_ack_reply": args.drop_ack_reply,
               "results": results, "passed": sum(r["passed"] for r in results),
               "failed": sum(not r["passed"] for r in results)}
    (evidence / "summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print(json.dumps({"event": "run-summary", **summary}), flush=True)
    print("Evidence directory:", evidence, flush=True)
    if summary["failed"]:
        raise RuntimeError(f"{summary['failed']} cluster round(s) failed; later passes do not erase failures")


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8", errors="backslashreplace")
    parser = argparse.ArgumentParser()
    parser.add_argument("--server", type=Path)
    parser.add_argument("--core-count", type=int, default=50000)
    parser.add_argument("--jobs-per-phase", type=int, default=6000)
    parser.add_argument("--repetitions", type=int, default=1)
    parser.add_argument("--fault-delay-ms", type=int, default=0)
    parser.add_argument("--drop-ack-reply", action="store_true")
    parser.add_argument("--server-trace", action="store_true")
    args = parser.parse_args()
    if not 1 <= args.core_count <= 1000000 or not 128 <= args.jobs_per_phase <= 1000000:
        parser.error("load counts must be within 1–1000000, with at least 128 jobs per phase")
    if not 1 <= args.repetitions <= 100:
        parser.error("repetitions must be within 1–100")
    if not 0 <= args.fault_delay_ms <= 2000:
        parser.error("fault delay must be within 0–2000ms")
    args.server = args.server.resolve() if args.server else ROOT / ".tools/nats-server" / (
        "nats-server.exe" if os.name == "nt" else "nats-server")
    subprocess.run(["moon", "build", "cmd/cluster_integration", "--target", "native"],
                   cwd=ROOT, check=True, timeout=90)
    asyncio.run(main(args))
