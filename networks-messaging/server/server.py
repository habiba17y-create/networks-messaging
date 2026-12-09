import asyncio
import json
import os
import time
from http import HTTPStatus
import websockets
from websockets import ConnectionClosed
from websockets.http11 import Response
from websockets.datastructures import Headers
from server.sync_store import SyncStore


class MessagingServer:
    def __init__(self, host: str = "0.0.0.0", port: int = 8765, web_dir: str = "client_web", db_path: str = "chat.db"):
        self.host = host
        self.port = port
        self.web_dir = web_dir

        # Active sessions: { user_id: {websocket, ...} } (one user may use several devices)
        self.active_clients: dict[str, set] = {}
        # Accounts, history and undelivered messages live on disk
        self.store = SyncStore(db_path)
        self.known_users: set[str] = set()

        # Real-time server metrics
        self.start_time = time.time()
        self.total_messages_routed = 0
        self.bytes_received = 0
        self.bytes_sent = 0
        self.reconnect_count = 0

    def serve_static_file(self, connection, request):
        """Serves client_web files (index.html, app.js, styles.css) & /metrics over HTTP."""
        # If the browser is requesting a WebSocket upgrade, let websockets handle it normally
        if request.headers.get("Upgrade", "").lower() == "websocket":
            return None

        path = request.path.split("?")[0]

        # Live JSON metrics endpoint for browser monitoring
        if path == "/metrics":
            payload = json.dumps(self.get_metrics_snapshot(), indent=2).encode("utf-8")
            return Response(
                HTTPStatus.OK,
                "OK",
                Headers([("Content-Type", "application/json"), ("Content-Length", str(len(payload)))]),
                payload,
            )

        if path == "/":
            path = "/index.html"

        # Prevent directory traversal and locate file inside client_web/
        safe_rel = os.path.normpath(path.lstrip("/"))
        file_path = os.path.join(self.web_dir, safe_rel)

        if os.path.isfile(file_path):
            ext = os.path.splitext(file_path)[1].lower()
            content_types = {
                ".html": "text/html; charset=utf-8",
                ".js": "application/javascript; charset=utf-8",
                ".css": "text/css; charset=utf-8",
            }
            content_type = content_types.get(ext, "application/octet-stream")
            with open(file_path, "rb") as f:
                body = f.read()
            return Response(
                HTTPStatus.OK,
                "OK",
                Headers([("Content-Type", content_type), ("Content-Length", str(len(body)))]),
                body,
            )

        return Response(HTTPStatus.NOT_FOUND, "Not Found", Headers(), b"404 Not Found")

    async def handle_client(self, websocket: websockets.ServerConnection):
        """Handles a single client's full lifecycle: log in -> route -> disconnect cleanup."""
        user_id = None
        try:
            async for raw_message in websocket:
                try:
                    if isinstance(raw_message, bytes):
                        raw_message = raw_message.decode("utf-8")
                    self.bytes_received += len(raw_message.encode("utf-8"))
                    data = json.loads(raw_message)
                    msg_type = data.get("type")
                except (UnicodeError, json.JSONDecodeError, AttributeError):
                    print("[!] Ignored malformed packet")
                    continue

                if msg_type in ("register", "login"):
                    if user_id is None:
                        user_id = await self._authenticate(websocket, msg_type, data)
                elif user_id is None:
                    await self._send_json(websocket, {"type": "error", "reason": "log in first"})
                elif msg_type == "message":
                    await self._handle_chat(websocket, user_id, data)
                elif msg_type == "ack":
                    self.store.mark_delivered(str(data.get("message_id", "")), user_id)

        except ConnectionClosed:
            print(f"[-] Socket closed for '{user_id or 'unregistered'}'")
        finally:
            # Graceful cleanup: remove dead socket without affecting other clients
            sockets = self.active_clients.get(user_id)
            if sockets and websocket in sockets:
                sockets.discard(websocket)
                if not sockets:
                    del self.active_clients[user_id]
                print(f"[*] Cleaned up '{user_id}' | Active clients: {self._connection_count()}")

    async def _authenticate(self, websocket, msg_type: str, data: dict) -> str | None:
        """Creates or checks an account, then sends the user list and full history."""
        user_id = str(data.get("user_id", "")).strip()
        password = str(data.get("password", ""))
        reason = None

        # Password hashing is slow on purpose, so run it off the event loop
        if not user_id or not password or user_id == "ALL":
            reason = "invalid username or password"
        elif msg_type == "register":
            if not await asyncio.to_thread(self.store.register_user, user_id, password):
                reason = "username already taken"
        elif not await asyncio.to_thread(self.store.verify_user, user_id, password):
            reason = "wrong username or password"

        if reason:
            await self._send_json(websocket, {"type": "auth_error", "reason": reason})
            return None

        if user_id in self.known_users:
            self.reconnect_count += 1
        self.known_users.add(user_id)
        self.active_clients.setdefault(user_id, set()).add(websocket)
        print(f"[+] '{user_id}' connected | Active clients: {self._connection_count()}")

        await self._send_json(websocket, {"type": "auth_ok", "user_id": user_id})
        # History includes everything missed while offline
        await self._send_json(websocket, {"type": "history", "messages": self.store.history(user_id)})

        users = {"type": "users", "users": self.store.list_users()}
        for sockets in list(self.active_clients.values()):
            for target in list(sockets):
                await self._send_json(target, users)
        return user_id

    async def _handle_chat(self, websocket, sender_id: str, data: dict):
        """Save first, then confirm to the sender, then deliver."""
        message_id = str(data.get("message_id", ""))
        recipient_id = str(data.get("recipient_id", ""))
        body = data.get("body")
        users = self.store.list_users()

        if not message_id or not isinstance(body, str) or (recipient_id != "ALL" and recipient_id not in users):
            await self._send_json(websocket, {"type": "error", "reason": "bad message", "message_id": message_id})
            return

        message = {
            "type": "message",
            "message_id": message_id,
            "sender_id": sender_id,  # taken from the login, so it cannot be faked
            "recipient_id": recipient_id,
            "body": body,
            "timestamp": time.time(),
        }
        targets = [u for u in users if u != sender_id] if recipient_id == "ALL" else [recipient_id]
        is_new = self.store.save_message(
            message_id, sender_id, recipient_id, body, message["timestamp"], targets
        )
        if not is_new and self.store.sender_of(message_id) != sender_id:
            await self._send_json(websocket, {"type": "error", "reason": "message_id in use", "message_id": message_id})
            return

        # "accepted" means the message is on disk. A resend is confirmed but not re-delivered.
        await self._send_json(websocket, {"type": "accepted", "message_id": message_id})
        if not is_new:
            print(f"[!] Duplicate message ignored: {message_id}")
            return

        # Deliver to the recipients, and mirror to the sender's other devices
        for user in set(targets) | {sender_id}:
            for target in list(self.active_clients.get(user, ())):
                if target is not websocket and await self._send_json(target, message):
                    self.total_messages_routed += 1

    async def _send_json(self, target: websockets.ServerConnection, payload: dict) -> bool:
        """Sends without letting one dead socket affect the others."""
        text = json.dumps(payload, ensure_ascii=False)
        try:
            await target.send(text)
        except ConnectionClosed:
            return False
        self.bytes_sent += len(text.encode("utf-8"))
        return True

    def _connection_count(self) -> int:
        return sum(len(s) for s in self.active_clients.values())

    def get_metrics_snapshot(self) -> dict:
        elapsed = max(time.time() - self.start_time, 1.0)
        return {
            "active_connections": self._connection_count(),
            "online_users": list(self.active_clients.keys()),
            "total_messages_routed": self.total_messages_routed,
            "messages_per_sec": round(self.total_messages_routed / elapsed, 2),
            "bytes_per_sec": round((self.bytes_received + self.bytes_sent) / elapsed, 2),
            "offline_queued_messages": self.store.pending_count(),
            "reconnect_count": self.reconnect_count,
        }

    async def report_metrics_loop(self, interval: int = 5):
        while True:
            await asyncio.sleep(interval)
            m = self.get_metrics_snapshot()
            print(
                f"[METRICS] Active: {m['active_connections']} | "
                f"Routed: {m['total_messages_routed']} ({m['messages_per_sec']} msg/s) | "
                f"Rate: {m['bytes_per_sec']} B/s | "
                f"Queued: {m['offline_queued_messages']} | Reconnects: {m['reconnect_count']}"
            )

    async def start(self):
        asyncio.create_task(self.report_metrics_loop())
        async with websockets.serve(
            self.handle_client,
            self.host,
            self.port,
            process_request=self.serve_static_file,
            ping_interval=5,  # notice a vanished phone within about 10 seconds
            ping_timeout=5,
        ):
            await asyncio.Future()  # Keep server running forever