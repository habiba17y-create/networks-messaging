import asyncio
import json
import os
import time
from collections import defaultdict
from http import HTTPStatus
import websockets
from websockets import ConnectionClosed
from websockets.http11 import Response
from websockets.datastructures import Headers


class MessagingServer:
    def __init__(self, host: str = "0.0.0.0", port: int = 8765, web_dir: str = "client_web"):
        self.host = host
        self.port = port
        self.web_dir = web_dir

        # Active user sessions: { user_id: websocket }
        self.active_clients: dict[str, websockets.ServerConnection] = {}
        # Offline mailbox: { user_id: [raw_json_str, ...] }
        self.offline_queues: dict[str, list[str]] = defaultdict(list)
        # Deduplication tracking
        self.seen_message_ids: set[str] = set()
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
        """Handles a single client's full lifecycle: register -> route -> disconnect cleanup."""
        user_id = None
        try:
            async for raw_message in websocket:
                if isinstance(raw_message, bytes):
                    raw_message = raw_message.decode("utf-8")

                self.bytes_received += len(raw_message.encode("utf-8"))
                data = json.loads(raw_message)
                msg_type = data.get("type")

                # 1. Control Plane: Register session & flush offline queue
                if msg_type == "register":
                    user_id = str(data.get("user_id", "")).strip()
                    if not user_id:
                        continue

                    if user_id in self.known_users:
                        self.reconnect_count += 1
                    self.known_users.add(user_id)

                    self.active_clients[user_id] = websocket
                    print(f"[+] '{user_id}' connected | Active clients: {len(self.active_clients)}")

                    await self._flush_offline_queue(user_id, websocket)
                    continue

                # 2. Deduplication check using message_id
                msg_id = data.get("message_id")
                if msg_id:
                    if msg_id in self.seen_message_ids:
                        print(f"[!] Duplicate message ignored: {msg_id}")
                        continue
                    self.seen_message_ids.add(msg_id)

                # 3. Data Plane: Route message to recipient (or broadcast to ALL)
                recipient_id = data.get("recipient_id")
                sender_id = data.get("sender_id", user_id)
                if recipient_id:
                    await self._route_message(recipient_id, raw_message, sender_id=sender_id)

        except ConnectionClosed:
            print(f"[-] Socket closed for '{user_id or 'unregistered'}'")
        except json.JSONDecodeError:
            print("[!] Ignored malformed JSON packet")
        finally:
            # Graceful cleanup: remove dead socket without affecting other clients
            if user_id and self.active_clients.get(user_id) is websocket:
                del self.active_clients[user_id]
                print(f"[*] Cleaned up '{user_id}' | Active clients: {len(self.active_clients)}")

    async def _route_message(self, recipient_id: str, raw_message: str, sender_id: str | None = None):
        """Delivers message immediately if recipient is online, otherwise queues it."""
        if recipient_id == "ALL":
            for uid, target_ws in list(self.active_clients.items()):
                if uid != sender_id:
                    await self._send_safe(uid, target_ws, raw_message)
            return

        target_ws = self.active_clients.get(recipient_id)
        if target_ws:
            await self._send_safe(recipient_id, target_ws, raw_message)
        else:
            self.offline_queues[recipient_id].append(raw_message)
            print(f"[Q] Queued for offline '{recipient_id}' (pending: {len(self.offline_queues[recipient_id])})")

    async def _send_safe(self, recipient_id: str, target_ws: websockets.ServerConnection, raw_message: str):
        try:
            await target_ws.send(raw_message)
            self.bytes_sent += len(raw_message.encode("utf-8"))
            self.total_messages_routed += 1
        except ConnectionClosed:
            self.offline_queues[recipient_id].append(raw_message)

    async def _flush_offline_queue(self, user_id: str, websocket: websockets.ServerConnection):
        """Automatically pushes all queued offline messages upon reconnection."""
        pending = self.offline_queues.pop(user_id, [])
        if pending:
            print(f"[->] Flushing {len(pending)} offline message(s) to '{user_id}'")
            for raw_msg in pending:
                await websocket.send(raw_msg)
                self.bytes_sent += len(raw_msg.encode("utf-8"))
                self.total_messages_routed += 1

    def get_metrics_snapshot(self) -> dict:
        elapsed = max(time.time() - self.start_time, 1.0)
        queued_total = sum(len(q) for q in self.offline_queues.values())
        return {
            "active_connections": len(self.active_clients),
            "online_users": list(self.active_clients.keys()),
            "total_messages_routed": self.total_messages_routed,
            "messages_per_sec": round(self.total_messages_routed / elapsed, 2),
            "bytes_per_sec": round((self.bytes_received + self.bytes_sent) / elapsed, 2),
            "offline_queued_messages": queued_total,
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
        ):
            await asyncio.Future()  # Keep server running forever