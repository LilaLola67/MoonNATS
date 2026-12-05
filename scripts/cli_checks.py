"""Verify the shipped CLI's declared data paths and output-file failure cleanup."""
import asyncio
import base64
import json
import os
from pathlib import Path
import subprocess
import uuid

import nats
from nats.js.errors import NotFoundError


ROOT = Path(__file__).resolve().parent.parent
EXE = ROOT / '_build/native/debug/build/cmd/moonnats/moonnats.exe'


def command(*args, success=True):
    result = subprocess.run([str(EXE), *args], cwd=ROOT,
        env={**os.environ, 'MOONNATS_URL': 'nats://127.0.0.1:14222'},
        capture_output=True, encoding='utf-8', timeout=15)
    assert (result.returncode == 0) == success, (args[0], result.stdout, result.stderr)
    if not success:
        assert isinstance(json.loads(result.stderr)['error'], str)
    return result.stdout


async def main():
    suffix = uuid.uuid4().hex
    stream, kv, objects = ['CLI_' + prefix + suffix for prefix in ('S_', 'K_', 'O_')]
    directory = ROOT / '.test-data' / ('cli-' + suffix)
    directory.mkdir()
    nc = await nats.connect('nats://127.0.0.1:14222')
    js = nc.jetstream()
    try:
        command('stream-create', stream, 'cli.' + suffix)
        command('consumer-create', stream, 'worker', 'cli.' + suffix)
        command('pub', 'cli.' + suffix, 'task')
        message = json.loads(command('fetch', stream, 'worker', '1'))
        assert base64.b64decode(message['data_base64']) == b'task'
        assert (await js.consumer_info(stream, 'worker')).num_ack_pending == 1
        command('kv-create', kv)
        command('kv-put', kv, 'key', 'value')
        assert base64.b64decode(json.loads(command('kv-get', kv, 'key'))['data_base64']) == b'value'
        command('object-create', objects)
        payload = bytes(i % 251 for i in range(8192))
        source, output = directory / 'source.bin', directory / 'output.bin'
        source.write_bytes(payload)
        command('object-put', objects, 'asset', str(source))
        command('object-get', objects, 'asset', str(output))
        assert output.read_bytes() == payload
        command('object-get', objects, 'asset', str(output), success=False)
        assert output.read_bytes() == payload and not list(directory.glob('*.part'))
        assert json.loads(command('object-list', objects))['name'] == 'asset'
        bucket = await js.object_store(objects)
        info = await bucket.get_info('asset')
        chunk = '$O.' + objects + '.C.' + info.nuid
        await js.purge_stream('OBJ_' + objects, subject=chunk)
        await js.publish(chunk, b'corrupt')
        missing = directory / 'corrupt.bin'
        command('object-get', objects, 'asset', str(missing), success=False)
        assert not missing.exists() and not list(directory.glob('*.part'))
        print('CLI: Stream/Consumer, manual-ACK fetch, KV, binary files, overwrite refusal and corrupt-download cleanup PASS')
    finally:
        for name in (stream, 'KV_' + kv, 'OBJ_' + objects):
            try:
                await js.delete_stream(name)
            except NotFoundError:
                pass
        await nc.close()


if __name__ == '__main__':
    asyncio.run(main())
