"""Performance measurements. Run from the project folder:  python -m benchmarks.benchmark

Starts its own temporary server, measures one-way latency (send -> recipient receives,
both timed by the same clock) and writes benchmarks/results.csv.
To measure a running server over Wi-Fi from a second laptop:  --url ws://<server-ip>:8765
"""
import argparse
import asyncio
import contextlib
import csv
import io
import json
import os
import statistics
import tempfile
import time
import uuid

import websockets

from server.server import MessagingServer

SAMPLES = 100
SIZE = 100  # message body length in characters


async def wait_for(ws, wanted):
    while True:
        data = json.loads(await ws.recv())
        if data["type"] == wanted:
            return data


async def join(url):
    ws = await websockets.connect(url, max_size=None)
    name = "bench-" + uuid.uuid4().hex[:8]
    await ws.send(json.dumps({"type": "register", "user_id": name, "password": "bench"}))
    await wait_for(ws, "history")
    return name, ws


async def measure(url, clients):
    """clients = total connected; they form pairs that all chat at the same moment."""
    joined = [await join(url) for _ in range(clients)]
    pairs = [(joined[i], joined[i + 1]) for i in range(0, clients, 2)]
    latencies = []

    async def chat(sender, receiver):
        (_, tx), (rx_name, rx) = sender, receiver
        for _ in range(SAMPLES):
            message_id = uuid.uuid4().hex
            start = time.perf_counter()
            await tx.send(json.dumps({"type": "message", "message_id": message_id,
                                      "recipient_id": rx_name, "body": "x" * SIZE}))
            while (await wait_for(rx, "message"))["message_id"] != message_id:
                pass
            latencies.append((time.perf_counter() - start) * 1000)
            await wait_for(tx, "accepted")

    await asyncio.gather(*(chat(s, r) for s, r in pairs))
    for _, ws in joined:
        await ws.close()
    return latencies


def summarize(experiment, setting, values):
    p95 = statistics.quantiles(values, n=20)[-1]
    row = {"experiment": experiment, "setting": setting, "samples": len(values),
           "mean_ms": round(statistics.mean(values), 2),
           "median_ms": round(statistics.median(values), 2), "p95_ms": round(p95, 2)}
    print(" | ".join(f"{k}={v}" for k, v in row.items()))
    return row


@contextlib.asynccontextmanager
async def local_server(db_path):
    app = MessagingServer(db_path=db_path)
    async with websockets.serve(app.handle_client, "127.0.0.1", 0) as server:
        yield f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}"
    app.store.close()


async def run(url):
    results = []

    async def record(experiment, setting, target, clients):
        # Hide the server's log lines while measuring
        with contextlib.redirect_stdout(io.StringIO()):
            values = await measure(target, clients)
        results.append(summarize(experiment, setting, values))

    if url:
        await record("latency over network", "2 clients", url, 2)
    else:
        with tempfile.TemporaryDirectory() as tmp:
            for label, path in (("RAM only", ":memory:"), ("saved to disk", os.path.join(tmp, "a.db"))):
                async with local_server(path) as target:
                    await record("storage overhead", label, target, 2)
            for clients in (2, 8, 16):
                async with local_server(os.path.join(tmp, f"s{clients}.db")) as target:
                    await record("scalability", f"{clients} clients", target, clients)

    with open(os.path.join(os.path.dirname(__file__), "results.csv"), "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=results[0].keys())
        writer.writeheader()
        writer.writerows(results)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--url")
    asyncio.run(run(parser.parse_args().url))