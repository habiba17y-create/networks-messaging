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
from server.protocols import (
    ChatMessage,
    PROTOCOL_JSON,
    PROTOCOL_CUSTOM_FRAME,
    SUPPORTED_PROTOCOLS,
    TYPE_TYPING,
    TYPING_START,
    TYPING_STOP,
    ProtocolError,
    decode_message,
    encode_message,
)


class MessagingServer:
    def __init__(self, host: str = "0.0.0.0", port: int = 8765, web_dir: str = "client_web", db_path: str = "chat.db"):
        self.host = host
        self.port = port
        self.web_dir = web_dir

        # Active sessions: { user_id: {websocket, ...} }
        self.active_clients: dict[str, set] = {}
        # Custom named groups: { "#team1": {"alice", "bob"} }
        self.groups: dict[str, set[str]] = {}
        # Per-connection protocol selection: { websocket: "json" | "custom_frame" }
        self.client_protocols: dict[object, str] = {}
        # Per-connection partial byte buffer for custom_frame streams
        self.client_byte_buffers: dict[object, bytes] = {}

        # Accounts, history and undelivered messages live on disk
        self.store = SyncStore(db_path)
        self.known_users: set[str] = set()

        # Real-time server metrics
        self.start_time = time.time()
        self.total_messages_routed = 0
        self.bytes_received = 0
        self.bytes_sent = 0
        self.reconnect_count = 0

    def _get_protocol(self, websocket) -> str:
        return self.client_protocols.get(websocket, PROTOCOL_JSON)

    def serve_static_file(self, connection, request):
        """Serves client_web files (index.html, app.js, styles.css) & /metrics over HTTP."""
        if request.headers.get("Upgrade", "").lower() == "websocket":
            return None

        path = request.path.split("?")[0]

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
        self.client_protocols[websocket] = PROTOCOL_JSON
        self.client_byte_buffers[websocket] = b""

        try:
            async for raw_message in websocket:
                if isinstance(raw_message, bytes):
                    self.bytes_received += len(raw_message)
                else:
                    self.bytes_received += len(raw_message.encode("utf-8"))

                # 1. If client uses custom_frame and sends binary frames, decode via protocols.py
                if self._get_protocol(websocket) == PROTOCOL_CUSTOM_FRAME and isinstance(raw_message, bytes):
                    buf = self.client_byte_buffers.get(websocket, b"") + raw_message
                    try:
                        while True:
                            chat_msg, rem = decode_message(buf, PROTOCOL_CUSTOM_FRAME)
                            buf = bytes(rem) if isinstance(rem, (bytes, bytearray)) else b""
                            if chat_msg is None:
                                break
                            await self._dispatch_protocol_message(websocket, user_id, chat_msg)
                    except ProtocolError as exc:
                        await self._send_json(websocket, {"type": "error", "reason": f"protocol error: {exc}"})
                        buf = b""
                    finally:
                        self.client_byte_buffers[websocket] = buf
                    continue

                # 2. Standard JSON packet path (supports auth, protocol switch, groups, chat, ack, typing)
                try:
                    text = raw_message.decode("utf-8") if isinstance(raw_message, bytes) else raw_message
                    data = json.loads(text)
                    if not isinstance(data, dict):
                        raise ValueError("JSON root must be an object")
                    msg_type = data.get("type")
                except (UnicodeError, json.JSONDecodeError, ValueError, AttributeError):
                    print("[!] Ignored malformed packet")
                    continue

                # Optional protocol switch ("json" or "custom_frame")
                requested_proto = data.get("protocol")
                if requested_proto in SUPPORTED_PROTOCOLS:
                    self.client_protocols[websocket] = requested_proto

                if msg_type == "set_protocol":
                    proto = data.get("protocol")
                    if proto in SUPPORTED_PROTOCOLS:
                        self.client_protocols[websocket] = proto
                        await self._send_json(websocket, {"type": "protocol_ok", "protocol": proto})
                    else:
                        await self._send_json(websocket, {"type": "error", "reason": "unsupported protocol"})
                    continue

                if msg_type in ("register", "login"):
                    if user_id is None:
                        user_id = await self._authenticate(websocket, msg_type, data)
                elif user_id is None:
                    await self._send_json(websocket, {"type": "error", "reason": "log in first"})
                elif msg_type == "create_group":
                    await self._handle_create_group(websocket, user_id, data)
                elif msg_type == "message":
                    await self._handle_chat(websocket, user_id, data)
                elif msg_type == TYPE_TYPING:
                    await self._handle_typing_json(websocket, user_id, data)
                elif msg_type == "ack":
                    self.store.mark_delivered(str(data.get("message_id", "")), user_id)

        except ConnectionClosed:
            print(f"[-] Socket closed for '{user_id or 'unregistered'}'")
        finally:
            sockets = self.active_clients.get(user_id)
            if sockets and websocket in sockets:
                sockets.discard(websocket)
                if not sockets:
                    del self.active_clients[user_id]
                print(f"[*] Cleaned up '{user_id}' | Active clients: {self._connection_count()}")
            self.client_protocols.pop(websocket, None)
            self.client_byte_buffers.pop(websocket, None)

    async def _handle_create_group(self, websocket, creator_id: str, data: dict):
        """Creates or updates a custom named group and notifies all online members."""
        raw_name = str(data.get("group_id", "")).strip().lower()
        if not raw_name:
            await self._send_json(websocket, {"type": "error", "reason": "group name required"})
            return

        group_name = raw_name if raw_name.startswith("#") else f"#{raw_name}"
        raw_members = data.get("members") or []
        members = {str(m).strip().lower() for m in raw_members if str(m).strip()}
        members.add(creator_id)

        self.groups.setdefault(group_name, set()).update(members)
        sorted_members = sorted(self.groups[group_name])
        print(f"[*] Group '{group_name}' updated: {sorted_members}")

        payload = {
            "type": "group_created",
            "group_id": group_name,
            "members": sorted_members,
        }
        for member in sorted_members:
            for target_ws in list(self.active_clients.get(member, ())):
                await self._send_json(target_ws, payload)

    async def _dispatch_protocol_message(self, websocket, user_id: str | None, chat_msg: ChatMessage):
        """Handles a ChatMessage decoded from custom_frame."""
        if user_id is None:
            await self._send_json(websocket, {"type": "error", "reason": "log in first"})
            return

        if chat_msg.msg_type == TYPE_TYPING:
            is_typing = chat_msg.payload == TYPING_START
            await self._forward_typing(
                sender_id=user_id,
                recipient_id=chat_msg.recipient or "ALL",
                is_typing=is_typing,
                msg_id=chat_msg.msg_id,
            )
        elif chat_msg.msg_type == "msg":
            await self._handle_chat(
                websocket,
                user_id,
                {
                    "message_id": chat_msg.msg_id,
                    "recipient_id": chat_msg.recipient,
                    "body": chat_msg.payload,
                },
            )

    async def _handle_typing_json(self, websocket, sender_id: str, data: dict):
        """Validates and forwards a JSON typing indicator in real time (never stored/queued)."""
        recipient_id = str(data.get("recipient_id") or data.get("recipient") or "ALL").strip()
        if "is_typing" in data and isinstance(data["is_typing"], bool):
            is_typing = data["is_typing"]
        else:
            raw_state = str(data.get("payload", "")).strip().lower()
            if raw_state in ("start", "typing", "true", "1"):
                is_typing = True
            elif raw_state in ("stop", "idle", "false", "0"):
                is_typing = False
            else:
                await self._send_json(websocket, {"type": "error", "reason": "invalid typing state"})
                return

        msg_id = str(data.get("message_id") or data.get("msg_id") or "")
        await self._forward_typing(
            sender_id=sender_id,
            recipient_id=recipient_id,
            is_typing=is_typing,
            msg_id=msg_id or None,
        )

    async def _forward_typing(self, sender_id: str, recipient_id: str, is_typing: bool, msg_id: str | None = None):
        """Forwards typing indicator to online target user(s) using protocols.py ChatMessage."""
        chat_msg = ChatMessage(
            msg_type=TYPE_TYPING,
            sender=sender_id,
            recipient=recipient_id,
            payload=TYPING_START if is_typing else TYPING_STOP,
            msg_id=msg_id or f"typing-{time.time_ns()}",
            timestamp=time.time(),
            protocol=PROTOCOL_JSON,
        )
        chat_msg.validate()

        if recipient_id == "ALL":
            target_users = [u for u in self.active_clients.keys() if u != sender_id]
        elif recipient_id.startswith("#"):
            target_users = [u for u in self.groups.get(recipient_id.lower(), set()) if u != sender_id]
        else:
            target_users = [recipient_id]

        for target_user in target_users:
            for target_ws in list(self.active_clients.get(target_user, ())):
                proto = self._get_protocol(target_ws)
                if proto == PROTOCOL_CUSTOM_FRAME:
                    wire = encode_message(chat_msg, protocol=PROTOCOL_CUSTOM_FRAME)
                    try:
                        await target_ws.send(wire)
                        self.bytes_sent += len(wire) if isinstance(wire, bytes) else len(wire.encode("utf-8"))
                    except ConnectionClosed:
                        pass
                else:
                    payload = {
                        "type": TYPE_TYPING,
                        "sender_id": sender_id,
                        "sender": sender_id,
                        "recipient_id": recipient_id,
                        "recipient": recipient_id,
                        "is_typing": is_typing,
                        "payload": TYPING_START if is_typing else TYPING_STOP,
                        "message_id": chat_msg.msg_id,
                        "timestamp": chat_msg.timestamp,
                    }
                    await self._send_json(target_ws, payload)

    async def _authenticate(self, websocket, msg_type: str, data: dict) -> str | None:
        """Creates or checks an account, then sends the user list, groups, and full history."""
        user_id = str(data.get("user_id", "")).strip()
        password = str(data.get("password", ""))
        reason = None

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
        await self._send_json(websocket, {"type": "history", "messages": self.store.history(user_id)})

        # Restore any groups this user belongs to
        for grp, members in self.groups.items():
            if user_id in members:
                await self._send_json(
                    websocket,
                    {"type": "group_created", "group_id": grp, "members": sorted(members)},
                )

        users = {"type": "users", "users": self.store.list_users()}
        for sockets in list(self.active_clients.values()):
            for target in list(sockets):
                await self._send_json(target, users)
        return user_id

    async def _handle_chat(self, websocket, sender_id: str, data: dict):
        """Save first, then confirm to the sender, then deliver (supports DM, ALL, and #groups)."""
        message_id = str(data.get("message_id", ""))
        recipient_id = str(data.get("recipient_id", "")).strip()
        body = data.get("body")
        users = self.store.list_users()
        is_group = recipient_id.startswith("#")

        if not message_id or not isinstance(body, str) or (
            recipient_id != "ALL" and not is_group and recipient_id not in users
        ):
            await self._send_json(websocket, {"type": "error", "reason": "bad message", "message_id": message_id})
            return

        if is_group:
            group_name = recipient_id.lower()
            self.groups.setdefault(group_name, set()).add(sender_id)
            recipient_id = group_name
            targets = [u for u in self.groups[group_name] if u != sender_id and u in users]
        elif recipient_id == "ALL":
            targets = [u for u in users if u != sender_id]
        else:
            targets = [recipient_id]

        message = {
            "type": "message",
            "message_id": message_id,
            "sender_id": sender_id,
            "recipient_id": recipient_id,
            "body": body,
            "timestamp": time.time(),
        }
        is_new = self.store.save_message(
            message_id, sender_id, recipient_id, body, message["timestamp"], targets
        )
        if not is_new and self.store.sender_of(message_id) != sender_id:
            await self._send_json(websocket, {"type": "error", "reason": "message_id in use", "message_id": message_id})
            return

        await self._send_json(websocket, {"type": "accepted", "message_id": message_id})
        if not is_new:
            print(f"[!] Duplicate message ignored: {message_id}")
            return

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
            "active_groups": {k: sorted(v) for k, v in self.groups.items()},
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
            ping_interval=5,
            ping_timeout=5,
        ):
            await asyncio.Future()