"""Fault complete upload replies after the real broker has persisted the data."""
import asyncio
import json
import os
import sys

import nats
from nats.js.errors import NotFoundError
from websockets.asyncio.server import serve
from websockets.exceptions import ConnectionClosed


async def main(command):
    upstream_port = int(os.environ.get('MOONNATS_UPLOAD_UPSTREAM_PORT', '14222'))
    mode = 'normal'
    counts = dict(lost_meta=0, lost_chunk=0, delayed_meta=0, unknown_meta=0,
                  blocked_lookup=0, unknown_404=0, replaced_lookup=0, failed_purge=0, reconciled=0)
    tasks, errors = set(), []
    oracle = await nats.connect(f'nats://127.0.0.1:{upstream_port}')
    js = oracle.jetstream()

    async def set_mode(msg):
        nonlocal mode
        mode = msg.data.decode()
        await msg.respond(b'ok')

    await oracle.subscribe('moon.upload.mode', cb=set_mode)
    await oracle.flush()

    async def requests(reader, writer, send, pending, subscriptions):
        while line := await reader.readline():
            fields = line.split()
            payload = b''
            if fields[0] == b'SUB':
                subscriptions[fields[1]] = fields[-1]
            if fields[0] in (b'PUB', b'HPUB'):
                payload = await reader.readexactly(int(fields[-1]) + 2)
                subject = fields[1]
                reply = fields[2] if len(fields) == (5 if fields[0] == b'HPUB' else 4) else None
                if reply is not None:
                    if b'.C.' in subject and subject.startswith(b'$O.UP_FAULT.'):
                        pending[reply] = ('chunk', mode)
                    elif b'.M.' in subject and subject.startswith(b'$O.UP_FAULT.'):
                        pending[reply] = ('metadata', mode)
                    elif subject == b'$JS.API.STREAM.MSG.GET.OBJ_UP_FAULT':
                        early = (mode == 'unknown-meta' and not counts['unknown_meta']) or (mode == 'unknown-404' and not counts['unknown_404'])
                        policy = 'normal' if early else mode
                        pending[reply] = ('lookup', policy)
                    elif subject == b'$JS.API.STREAM.PURGE.OBJ_UP_FAULT' and mode == 'fail-purge':
                        assert counts['failed_purge'] == 0
                        counts['failed_purge'] += 1
                        data = json.dumps({'error': {'code': 503, 'err_code': 10008,
                            'description': 'injected cleanup failure'}}).encode()
                        await send(b'MSG ' + reply + b' ' + subscriptions[reply] +
                                   b' ' + str(len(data)).encode() + b'\r\n' + data + b'\r\n')
                        continue
            writer.write(line + payload)
            await writer.drain()

    async def responses(reader, send, pending, deferred):
        while line := await reader.readline():
            fields = line.split()
            payload = b''
            if fields[0] in (b'MSG', b'HMSG'):
                payload = await reader.readexactly(int(fields[-1]) + 2)
                kind, policy = pending.pop(fields[1], ('', ''))
                if kind in ('metadata', 'chunk'):
                    ack = json.loads(payload)
                    assert ack.get('stream') == 'OBJ_UP_FAULT' and ack.get('seq', 0) > 0, ack
                    if kind == 'metadata' and policy == 'lost-meta-ack':
                        counts['lost_meta'] += 1
                        continue
                    if kind == 'metadata' and policy == 'unknown-meta':
                        counts['unknown_meta'] += 1
                        continue
                    if kind == 'metadata' and policy == 'unknown-404':
                        counts['unknown_404'] += 1
                        continue
                    if kind == 'chunk' and policy == 'lost-chunk-ack':
                        counts['lost_chunk'] += 1
                        await oracle.publish('moon.upload.phase', b'chunk')
                        await oracle.flush()
                        continue
                    if kind == 'metadata' and policy == 'delayed-meta-ack':
                        counts['delayed_meta'] += 1
                        frame = line + payload
                        async def later(frame=frame):
                            await asyncio.sleep(0.15)
                            await send(frame)
                        deferred.append(asyncio.create_task(later()))
                        await oracle.publish('moon.upload.phase', b'metadata')
                        await oracle.flush()
                        continue
                if kind == 'lookup':
                    if policy == 'unknown-meta':
                        counts['blocked_lookup'] += 1
                        continue
                    if policy == 'unknown-404':
                        counts['replaced_lookup'] += 1
                        data = json.dumps({'error': {'code': 404, 'err_code': 10037,
                            'description': 'injected stale metadata lookup'}}).encode()
                        assert fields[0] == b'MSG'
                        fields[-1] = str(len(data)).encode()
                        line, payload = b' '.join(fields) + b'\r\n', data + b'\r\n'
                    if policy == 'lost-meta-ack':
                        counts['reconciled'] += 1
            await send(line + payload)

    async def bridge(reader, writer, websocket=None):
        task = asyncio.current_task()
        tasks.add(task)
        upstream, directions, deferred = None, [], []
        try:
            server_reader, upstream = await asyncio.open_connection('127.0.0.1', upstream_port)
            pending, subscriptions = {}, {}
            async def send(data):
                if websocket is None:
                    writer.write(data)
                    await writer.drain()
                else:
                    await websocket.send(data)
            if websocket is not None:
                reader = asyncio.StreamReader()
                async def receive():
                    try:
                        async for data in websocket:
                            reader.feed_data(data if isinstance(data, bytes) else data.encode())
                    finally:
                        reader.feed_eof()
                directions.append(asyncio.create_task(receive()))
            directions.extend([
                asyncio.create_task(requests(reader, upstream, send, pending, subscriptions)),
                asyncio.create_task(responses(server_reader, send, pending, deferred)),
            ])
            done, _ = await asyncio.wait(directions, return_when=asyncio.FIRST_COMPLETED)
            for finished in done:
                finished.result()
        except (OSError, asyncio.IncompleteReadError, ConnectionClosed):
            pass
        except Exception as error:
            errors.append(error)
        finally:
            for child in directions + deferred:
                child.cancel()
            await asyncio.gather(*directions, *deferred, return_exceptions=True)
            if websocket is None:
                writer.close()
            else:
                await websocket.close()
            if upstream is not None:
                upstream.close()
            tasks.discard(task)

    try:
        try:
            await js.delete_stream('OBJ_UP_FAULT')
        except NotFoundError:
            pass
        async def ws_bridge(websocket):
            await bridge(None, None, websocket)
        is_js = command[0] == 'node'
        listener = await serve(ws_bridge, '127.0.0.1', 0, compression=None) if is_js else await asyncio.start_server(bridge, '127.0.0.1', 0)
        async with listener:
            port = listener.sockets[0].getsockname()[1]
            process = await asyncio.create_subprocess_exec(*command, '--faults',
                env={**os.environ, 'MOONNATS_FAULT_URL': f"{'ws' if is_js else 'nats'}://127.0.0.1:{port}"})
            try:
                async with asyncio.timeout(30):
                    code = await process.wait()
                    assert code == 0, ('object upload fault client failed', counts, errors)
            finally:
                if process.returncode is None:
                    process.kill()
                    await process.wait()
        assert not errors, errors
        assert all(counts[x] == 1 for x in ('lost_meta', 'lost_chunk', 'delayed_meta', 'unknown_meta', 'blocked_lookup', 'unknown_404', 'replaced_lookup', 'failed_purge')), counts
        assert counts['reconciled'] >= 1, counts
        state = (await js.stream_info('OBJ_UP_FAULT')).state
        assert state.messages == 8 and state.consumer_count == 0, state
        bucket = await js.object_store('UP_FAULT')
        expected = dict(lost=b'replacement', **{'cancel-meta': b'committed', 'unknown': b'kept until verified', 'unknown-404': b'404 does not prove rejection'})
        for name, data in expected.items():
            assert (await bucket.get(name)).data == data
        assert {item.name for item in await bucket.list()} == set(expected)
        print('Object upload oracle:', json.dumps(counts), 'exact stored messages, official-SDK contents and zero Consumers PASS')
    finally:
        for task in tuple(tasks):
            task.cancel()
        await asyncio.gather(*tuple(tasks), return_exceptions=True)
        try:
            await js.delete_stream('OBJ_UP_FAULT')
        except NotFoundError:
            pass
        finally:
            await oracle.close()


if __name__ == '__main__':
    asyncio.run(main(sys.argv[1:]))
