"""Independent interop oracle. Requires nats-py==2.16.0; test-only."""
import asyncio, base64, json
import nats
from nats.js import api
async def main():
    nc=await nats.connect('nats://127.0.0.1:14222')
    try:
        js=nc.jetstream()
        kv=await js.key_value('MN_ORACLE')
        assert (await kv.get('moon.value')).value == b'from-moonbit'
        await kv.put('python.value',b'from-python')
        objects=await js.object_store('MN_ORACLE')
        assert (await objects.get('moon.bin')).data == bytes(i%251 for i in range(300000))
        assert (await objects.get('moon-empty')).data == b''
        assert (await objects.get('meta-renamed')).data == b'metadata interop'
        renamed = await objects.get_info('meta-renamed')
        assert renamed.headers['Tag'] == ['one', 'two']
        # nats-py 2.16.0 does not expose ObjectInfo.metadata; verify the standard
        # metadata field through its raw stream-message API as well.
        meta_subject = '$O.MN_ORACLE.M.' + base64.urlsafe_b64encode(b'meta-renamed').decode()
        raw = await js.get_last_msg('OBJ_MN_ORACLE', meta_subject)
        assert json.loads(raw.data)['metadata'] == {'role': 'interop'}
        assert (await objects.get('moon-link')).data == bytes(i%251 for i in range(300000))
        for name in ('release-current', 'release-retired', 'release-recycled'):
            assert (await objects.get(name)).data == b'version-two'
            info = await objects.get_info(name)
            assert not info.deleted and info.options.link.bucket == 'MN_ORACLE'
            assert info.options.link.name == 'release-v2'
        await objects.put('python.bin',bytes(i%199 for i in range(200000)))
        await objects.put('python-empty',b'')
        await objects.put('python-link',b'',meta=api.ObjectMeta(options=api.ObjectMetaOptions(max_chunk_size=131072,link=api.ObjectLink(bucket='MN_ORACLE',name='python.bin'))))
        await objects.put('python-retired',b'deleted object from official SDK')
        await objects.delete('python-retired')
        print('oracle: retargeted and recreated MoonNATS links resolve to version two PASS')
        print('oracle: nats-py read MoonNATS KV and Object Store PASS')
    finally:
        await nc.close()
asyncio.run(main())
