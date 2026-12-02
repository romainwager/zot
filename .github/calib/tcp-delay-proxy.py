"""tcp-delay-proxy.py - a TCP relay on loopback that holds what a client sends for a fixed delay.

Usage: python3 -I tcp-delay-proxy.py <listen port> <target port> <delay in milliseconds> [<counts file>]
Stands between zot and the bench redis. Each chunk read from a client connection (up to 64 KiB, whatever
one read returns) waits <delay> ms before it goes to the server; answers go back at once. The relay does
not parse the redis protocol: a chunk is usually one command or one pipeline, but nothing guarantees it.
Order is kept per connection. Listens on 127.0.0.1 only, forwards to 127.0.0.1:<target port>.
On SIGTERM it writes the number of connections, of delayed chunks and of bytes to <counts file> and stops.
"""
import asyncio
import signal
import sys

listen, target, delay = int(sys.argv[1]), int(sys.argv[2]), int(sys.argv[3]) / 1000.0
counts_file = sys.argv[4] if len(sys.argv) > 4 else None
counts = {"connections": 0, "delayed_chunks": 0, "client_bytes": 0}


async def pump(reader, writer, wait):
    try:
        while True:
            data = await reader.read(65536)
            if not data:
                break
            if wait:
                counts["delayed_chunks"] += 1
                counts["client_bytes"] += len(data)
                await asyncio.sleep(wait)
            writer.write(data)
            await writer.drain()
    except (ConnectionError, asyncio.CancelledError):
        pass
    finally:
        try:
            writer.close()
        except Exception:
            pass


async def handle(creader, cwriter):
    counts["connections"] += 1
    try:
        sreader, swriter = await asyncio.open_connection("127.0.0.1", target)
    except OSError:
        cwriter.close()
        return
    await asyncio.gather(pump(creader, swriter, delay), pump(sreader, cwriter, 0))


async def main():
    stop = asyncio.Event()
    asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, stop.set)
    server = await asyncio.start_server(handle, "127.0.0.1", listen)
    await stop.wait()
    if counts_file:
        with open(counts_file, "w") as f:
            f.write("delay %g ms: %d connections, %d delayed chunks, %d bytes from clients\n" % (
                delay * 1000, counts["connections"], counts["delayed_chunks"], counts["client_bytes"]))
    server.close()


asyncio.run(main())
