"""Deliver real broker terminal statuses before their in-transit payload frames."""
import asyncio
import json
import os
import sys

import nats
from nats.js.errors import NotFoundError
from websockets.asyncio.server import serve
from websockets.exceptions import ConnectionClosed


async def main(command):
    reordered = {}
    tasks = set()
    errors = []
    oracle = await nats.connect("nats://127.0.0.1:14222")
    js = oracle.jetstream()

    async def responses(reader, send):
        held = {}
        consumers = {}
        while line := await reader.readline():
            fields = line.split()
            payload = b""
            if fields[0] in (b"MSG", b"HMSG"):
                payload = await reader.readexactly(int(fields[-1]) + 2)
                sid = fields[2]
                ack = next((part for part in fields if part.startswith(b"$JS.ACK.MN_PULL_ORDER.")), None)
                if ack is not None:
                    consumers[sid] = ack.split(b".")[3].decode()
                    held.setdefault(sid, []).append(line + payload)
                    continue
                if fields[0] == b"HMSG" and sid in held and payload.startswith((
                        b"NATS/1.0 409 Batch Completed", b"NATS/1.0 408 Request Timeout",
                        b"NATS/1.0 409 Message Size Exceeds MaxBytes")):
                    await send(line + payload)
                    await asyncio.sleep(0.02)
                    frames = held.pop(sid)
                    name = consumers.pop(sid)
                    reordered[name] = reordered.get(name, 0) + 1
                    if name == "missing":
                        frames.pop()
                    for frame in frames:
                        await send(frame)
                    continue
            await send(line + payload)

    async def requests(reader, writer):
        while data := await reader.read(65536):
            writer.write(data)
            await writer.drain()

    async def bridge(reader, writer, websocket=None):
        task = asyncio.current_task()
        tasks.add(task)
        upstream = None
        directions = []
        try:
            server_reader, upstream = await asyncio.open_connection("127.0.0.1", 14222)
            async def send(data):
                if websocket is None:
                    writer.write(data)
                    await writer.drain()
                else:
                    await websocket.send(data)

            async def ws_requests():
                async for data in websocket:
                    upstream.write(data if isinstance(data, bytes) else data.encode())
                    await upstream.drain()

            directions = [asyncio.create_task(requests(reader, upstream) if websocket is None else ws_requests()),
                          asyncio.create_task(responses(server_reader, send))]
            done, _ = await asyncio.wait(directions, return_when=asyncio.FIRST_COMPLETED)
            for finished in done:
                finished.result()
        except (OSError, asyncio.IncompleteReadError, ConnectionClosed):
            pass
        except Exception as error:
            errors.append(error)
        finally:
            for direction in directions:
                direction.cancel()
            await asyncio.gather(*directions, return_exceptions=True)
            if websocket is None:
                writer.close()
            else:
                await websocket.close()
            if upstream is not None:
                upstream.close()
            tasks.discard(task)

    try:
        try:
            await js.delete_stream("MN_PULL_ORDER")
        except NotFoundError:
            pass
        async def ws_bridge(websocket):
            await bridge(None, None, websocket)

        is_js = command[0] == "node"
        server = await serve(ws_bridge, "127.0.0.1", 0, compression=None) if is_js else await asyncio.start_server(bridge, "127.0.0.1", 0)
        async with server:
            port = server.sockets[0].getsockname()[1]
            process = await asyncio.create_subprocess_exec(*command,
                env={**os.environ, "MOONNATS_FAULT_URL": f"{'ws' if is_js else 'nats'}://127.0.0.1:{port}"})
            try:
                async with asyncio.timeout(15):
                    code = await process.wait()
                    assert code == 0, f"pull ordering client exited with {code}"
            finally:
                if process.returncode is None:
                    process.kill()
                    await process.wait()
        assert not errors, errors
        assert reordered == {"complete": 1, "expired": 1, "bytes": 2, "managed": 1, "missing": 1}, reordered
        for name in ("complete", "expired", "bytes", "managed"):
            info = await js.consumer_info("MN_PULL_ORDER", name)
            assert info.ack_floor.stream_seq == 3 and info.num_ack_pending == info.num_pending == 0
        info = await js.consumer_info("MN_PULL_ORDER", "missing")
        assert info.ack_floor.stream_seq == 0 and info.num_ack_pending == 3
        print("Pull ordering oracle:", json.dumps(reordered), "exact ACK floors and missing-delivery preservation PASS")
    finally:
        for task in tuple(tasks):
            task.cancel()
        await asyncio.gather(*tuple(tasks), return_exceptions=True)
        try:
            await js.delete_stream("MN_PULL_ORDER")
        except NotFoundError:
            pass
        finally:
            await oracle.close()


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1:]))
