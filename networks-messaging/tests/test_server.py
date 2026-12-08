"""End-to-end checks of registration and persistence.  Run:  python -m unittest -v tests.test_server"""
import asyncio
import json
import os
import tempfile
import unittest

import websockets

from server.server import MessagingServer

TRICKY = 'مرحبا "quotes" {braces} | back\\slash \\n \\t\nsecond line'


class Client:
    def __init__(self, ws):
        self.ws = ws

    async def send(self, **payload):
        await self.ws.send(json.dumps(payload))

    async def recv(self, wanted):
        while True:
            data = json.loads(await asyncio.wait_for(self.ws.recv(), 5))
            if data["type"] == wanted:
                return data


class ServerTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db = os.path.join(self.tmp.name, "chat.db")
        await self.start()

    async def start(self):
        self.app = MessagingServer(db_path=self.db)
        self.server = await websockets.serve(self.app.handle_client, "127.0.0.1", 0)
        self.url = f"ws://127.0.0.1:{self.server.sockets[0].getsockname()[1]}"

    async def stop(self):
        self.server.close()
        await self.server.wait_closed()
        self.app.store.close()

    async def asyncTearDown(self):
        await self.stop()
        self.tmp.cleanup()

    async def connect(self, user, password="pw", kind="register"):
        client = Client(await websockets.connect(self.url))
        await client.send(type=kind, user_id=user, password=password)
        return client

    async def test_wrong_password_and_hashing(self):
        await (await self.connect("a", "secret123")).recv("auth_ok")
        await (await self.connect("a", "nope", "login")).recv("auth_error")
        await (await self.connect("a", "x")).recv("auth_error")  # name taken
        stored = self.app.store._db.execute("SELECT password_hash FROM users").fetchone()[0]
        self.assertNotIn(b"secret123", stored)

    async def test_offline_restart_second_device_and_duplicates(self):
        a = await self.connect("a")
        await a.recv("auth_ok")
        b = await self.connect("b")
        await b.recv("auth_ok")
        await b.ws.close()

        for message_id, body in (("1", TRICKY), ("2", "two"), ("2", "two")):  # last is a resend
            await a.send(type="message", message_id=message_id, recipient_id="b", body=body)
            await a.recv("accepted")

        await self.stop()
        await self.start()

        for _device in range(2):
            b = await self.connect("b", kind="login")
            messages = (await b.recv("history"))["messages"]
            self.assertEqual([m["body"] for m in messages], [TRICKY, "two"])

    async def test_privacy_and_live_delivery(self):
        a, b, c = [await self.connect(u) for u in "abc"]
        for client in (a, b, c):
            await client.recv("history")
        await a.send(type="message", message_id="1", recipient_id="b", body="hi", sender_id="c")
        self.assertEqual((await b.recv("message"))["sender_id"], "a")
        self.assertEqual(self.app.store.history("c"), [])
        self.assertEqual(self.app.store.pending_count(), 1)
        await b.send(type="ack", message_id="1")
        await asyncio.sleep(0.1)
        self.assertEqual(self.app.store.pending_count(), 0)


if __name__ == "__main__":
    unittest.main()
