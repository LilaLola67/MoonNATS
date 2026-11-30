"""Drop one real server ACK confirmation while preserving the ACK itself."""
import asyncio
from contextlib import asynccontextmanager


@asynccontextmanager
async def lost_ack_confirmation(upstream_port):
    state = {"dropped": 0}
    connections = set()
    errors = []

    async def responses(reader, writer):
        while line := await reader.readline():
            fields = line.split()
            payload = b""
            if fields[0] in (b"MSG", b"HMSG"):
                payload = await reader.readexactly(int(fields[-1]) + 2)
                if (fields[0] == b"MSG" and fields[1].startswith(b"_INBOX.")
                        and payload == b"\r\n" and state["dropped"] == 0):
                    state["dropped"] += 1
                    continue
            writer.write(line + payload)
            await writer.drain()

    async def requests(reader, writer):
        while data := await reader.read(65536):
            writer.write(data)
            await writer.drain()

    async def bridge(reader, writer):
        current = asyncio.current_task()
        connections.add(current)
        upstream = None
        directions = []
        try:
            server_reader, upstream = await asyncio.open_connection("127.0.0.1", upstream_port)
            directions = [asyncio.create_task(requests(reader, upstream)),
                          asyncio.create_task(responses(server_reader, writer))]
            await asyncio.wait(directions, return_when=asyncio.FIRST_COMPLETED)
            for task in directions:
                if task.done() and not task.cancelled():
                    task.result()
        except (OSError, asyncio.IncompleteReadError):
            pass
        except Exception as error:
            errors.append(error)
        finally:
            for task in directions:
                task.cancel()
            await asyncio.gather(*directions, return_exceptions=True)
            writer.close()
            if upstream is not None:
                upstream.close()
            connections.discard(current)

    server = await asyncio.start_server(bridge, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    try:
        async with server:
            yield f"nats://127.0.0.1:{port}", state
    finally:
        for task in tuple(connections):
            task.cancel()
        await asyncio.gather(*tuple(connections), return_exceptions=True)
        if errors:
            raise RuntimeError("ACK confirmation proxy failed") from errors[0]
