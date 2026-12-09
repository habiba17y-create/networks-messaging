import asyncio
import json
import mimetypes
import os
import socket
import time
from http import HTTPStatus
from pathlib import Path
from typing import Dict, Optional, Set, Union

import websockets
from websockets.datastructures import Headers
from websockets.http11 import Response

try:
    from .sync_store import SyncStore
except ImportError:
    from sync_store import SyncStore

BASE_DIR = Path(__file__).resolve().parent.parent
WEB_DIR = BASE_DIR / "client_web"
DB_PATH = BASE_DIR / "chat.db"


def get_local_ip() -> str:
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
            s.connect(("8.8.8.8", 80))
            return s.getsockname()[0]
    except Exception:
        return "127.0.0.1"


class MessagingServer:
    def __init__(
        self,
        host: str = "0.0.0.0",
        port: int = 8765,
        web_dir: Union[Path, str] = WEB_DIR,
        db_path: Union[Path, str] = DB_PATH,
    ):
        self.host = host
        self.port = port
        self.web_dir = Path(web_dir)
        self.store = SyncStore(str(db_path))
        self.active_connections: Dict[str, websockets.ServerConnection] = {}
        self.groups: Dict[str, Set[str]] = {}
        self.metrics = {
            "total_connections": 0,
            "reconnect_count": 0,
            "total_messages_routed": 0,
            "offline_queued_messages": 0,
            "auth_failures": 0,
        }
        self.seen_users: Set[str] = set()

    def _serve_http(self, connection, request):
        if request.headers.get("Upgrade", "").lower() == "websocket":
            return None

        path = request.path.split("?", 1)[0]

        if path == "/metrics":
            payload = json.dumps(
                {
                    **self.metrics,
                    "active_users": sorted(self.active_connections.keys()),
                    "active_groups": {k: sorted(v) for k, v in self.groups.items()},
                },
                indent=2,
            ).encode("utf-8")
            headers = Headers(
                [
                    ("Content-Type", "application/json; charset=utf-8"),
                    ("Content-Length", str(len(payload))),
                    ("Cache-Control", "no-store"),
                ]
            )
            return Response(HTTPStatus.OK, "OK", headers, payload)

        if path == "/" or path == "":
            file_path = self.web_dir / "index.html"
        else:
            rel = path.lstrip("/")
            file_path = (self.web_dir / rel).resolve()
            if not str(file_path).startswith(str(self.web_dir.resolve())):
                return Response(HTTPStatus.FORBIDDEN, "Forbidden", Headers(), b"Forbidden")

        if not file_path.is_file():
            return Response(HTTPStatus.NOT_FOUND, "Not Found", Headers(), b"Not Found")

        content_type, _ = mimetypes.guess_type(str(file_path))
        if not content_type:
            content_type = "application/octet-stream"

        data = file_path.read_bytes()
        headers = Headers(
            [
                ("Content-Type", content_type),
                ("Content-Length", str(len(data))),
                ("Cache-Control", "no-store"),
            ]
        )
        return Response(HTTPStatus.OK, "OK", headers, data)

    def _list_users(self) -> list[str]:
        if hasattr(self.store, "list_users"):
            return list(self.store.list_users())
        if hasattr(self.store, "get_users"):
            return list(self.store.get_users())
        return []

    def _register_user(self, user_id: str, password: str) -> bool:
        if hasattr(self.store, "register_user"):
            return bool(self.store.register_user(user_id, password))
        if hasattr(self.store, "create_user"):
            return bool(self.store.create_user(user_id, password))
        return True

    def _authenticate_user(self, user_id: str, password: str) -> bool:
        if hasattr(self.store, "authenticate_user"):
            return bool(self.store.authenticate_user(user_id, password))
        if hasattr(self.store, "verify_user"):
            return bool(self.store.verify_user(user_id, password))
        if hasattr(self.store, "check_password"):
            return bool(self.store.check_password(user_id, password))
        return True

    def _save_message(self, msg_id: str, sender: str, recipient: str, body: str, ts: float):
        if hasattr(self.store, "save_message"):
            self.store.save_message(msg_id, sender, recipient, body, ts)
        elif hasattr(self.store, "store_message"):
            self.store.store_message(msg_id, sender, recipient, body, ts)
        elif hasattr(self.store, "add_message"):
            self.store.add_message(msg_id, sender, recipient, body, ts)

    async def _broadcast_users(self):
        users = sorted(set(self._list_users()) | set(self.active_connections.keys()))
        payload = json.dumps({"type": "users", "users": users})
        for uid, ws in list(self.active_connections.items()):
            try:
                await ws.send(payload)
            except Exception:
                pass

    async def _broadcast_group_update(self, group_name: str):
        members = sorted(self.groups.get(group_name, set()))
        payload = json.dumps(
            {
                "type": "group_created",
                "group_id": group_name,
                "members": members,
            }
        )
        for member in members:
            ws = self.active_connections.get(member)
            if ws:
                try:
                    await ws.send(payload)
                except Exception:
                    pass

    async def _deliver_history(self, user_id: str, websocket: websockets.ServerConnection):
        if not hasattr(self.store, "history"):
            return
        rows = self.store.history(user_id)
        if not rows:
            return
        formatted = []
        for row in rows:
            if isinstance(row, dict):
                formatted.append(
                    {
                        "message_id": row.get("message_id") or row.get("id"),
                        "sender_id": row.get("sender_id") or row.get("sender"),
                        "recipient_id": row.get("recipient_id") or row.get("recipient"),
                        "body": row.get("body") or row.get("text") or "",
                        "timestamp": row.get("timestamp") or time.time(),
                    }
                )
            elif isinstance(row, (tuple, list)) and len(row) >= 5:
                formatted.append(
                    {
                        "message_id": row[0],
                        "sender_id": row[1],
                        "recipient_id": row[2],
                        "body": row[3],
                        "timestamp": row[4],
                    }
                )
        await websocket.send(json.dumps({"type": "history", "messages": formatted}))

    async def handle_client(self, websocket: websockets.ServerConnection):
        self.metrics["total_connections"] += 1
        user_id: Optional[str] = None

        try:
            async for raw in websocket:
                try:
                    data = json.loads(raw)
                except json.JSONDecodeError:
                    await websocket.send(json.dumps({"type": "error", "reason": "malformed json"}))
                    continue

                if not isinstance(data, dict):
                    await websocket.send(json.dumps({"type": "error", "reason": "invalid packet"}))
                    continue

                pkt_type = str(data.get("type", "")).strip().lower()

                if pkt_type in ("register", "login"):
                    candidate = str(data.get("user_id", "")).strip().lower()
                    password = str(data.get("password", ""))
                    if not candidate or not password:
                        self.metrics["auth_failures"] += 1
                        await websocket.send(
                            json.dumps({"type": "auth_error", "reason": "username and password required"})
                        )
                        continue

                    if pkt_type == "register":
                        ok = self._register_user(candidate, password)
                        if not ok:
                            self.metrics["auth_failures"] += 1
                            await websocket.send(
                                json.dumps({"type": "auth_error", "reason": "username already taken"})
                            )
                            continue
                    else:
                        ok = self._authenticate_user(candidate, password)
                        if not ok:
                            self.metrics["auth_failures"] += 1
                            await websocket.send(
                                json.dumps({"type": "auth_error", "reason": "invalid credentials"})
                            )
                            continue

                    user_id = candidate
                    if user_id in self.seen_users:
                        self.metrics["reconnect_count"] += 1
                    self.seen_users.add(user_id)

                    old_ws = self.active_connections.get(user_id)
                    if old_ws and old_ws is not websocket:
                        try:
                            await old_ws.close()
                        except Exception:
                            pass

                    self.active_connections[user_id] = websocket
                    print(f"[+] Authenticated '{user_id}'")

                    await websocket.send(json.dumps({"type": "auth_ok", "user_id": user_id}))
                    await self._broadcast_users()
                    await self._deliver_history(user_id, websocket)

                    for grp, members in self.groups.items():
                        if user_id in members:
                            await websocket.send(
                                json.dumps(
                                    {
                                        "type": "group_created",
                                        "group_id": grp,
                                        "members": sorted(members),
                                    }
                                )
                            )
                    continue

                if not user_id:
                    await websocket.send(json.dumps({"type": "error", "reason": "authenticate first"}))
                    continue

                if pkt_type == "create_group":
                    raw_name = str(data.get("group_id", "")).strip().lower()
                    if not raw_name:
                        await websocket.send(json.dumps({"type": "error", "reason": "group name required"}))
                        continue

                    group_name = raw_name if raw_name.startswith("#") else f"#{raw_name}"
                    raw_members = data.get("members") or []
                    members = {str(m).strip().lower() for m in raw_members if str(m).strip()}
                    members.add(user_id)

                    if group_name not in self.groups:
                        self.groups[group_name] = set()
                    self.groups[group_name].update(members)

                    print(f"[*] Group '{group_name}' updated: {sorted(self.groups[group_name])}")
                    await self._broadcast_group_update(group_name)
                    continue

                if pkt_type == "message":
                    msg_id = str(data.get("message_id") or f"msg-{time.time_ns()}")
                    recipient = str(data.get("recipient_id", "")).strip()
                    body = str(data.get("body", ""))
                    ts = time.time()

                    if not recipient:
                        await websocket.send(json.dumps({"type": "error", "reason": "recipient_id required"}))
                        continue

                    if recipient.upper() in ("ALL", "#ALL"):
                        all_users = set(self._list_users()) | set(self.active_connections.keys())
                        all_users.discard(user_id)
                        for target in all_users:
                            per_msg_id = f"{msg_id}:{target}"
                            self._save_message(per_msg_id, user_id, target, body, ts)
                            self.metrics["total_messages_routed"] += 1
                            target_ws = self.active_connections.get(target)
                            if target_ws:
                                await target_ws.send(
                                    json.dumps(
                                        {
                                            "type": "message",
                                            "message_id": per_msg_id,
                                            "sender_id": user_id,
                                            "recipient_id": "ALL",
                                            "body": body,
                                            "timestamp": ts,
                                        }
                                    )
                                )
                            else:
                                self.metrics["offline_queued_messages"] += 1

                        await websocket.send(json.dumps({"type": "accepted", "message_id": msg_id}))

                    elif recipient.startswith("#"):
                        group_name = recipient.lower()
                        members = self.groups.get(group_name, {user_id})
                        for member in members:
                            if member == user_id:
                                continue
                            per_msg_id = f"{msg_id}:{member}"
                            self._save_message(per_msg_id, user_id, member, f"[{group_name}] {body}", ts)
                            self.metrics["total_messages_routed"] += 1
                            target_ws = self.active_connections.get(member)
                            if target_ws:
                                await target_ws.send(
                                    json.dumps(
                                        {
                                            "type": "message",
                                            "message_id": per_msg_id,
                                            "sender_id": user_id,
                                            "recipient_id": group_name,
                                            "body": body,
                                            "timestamp": ts,
                                        }
                                    )
                                )
                            else:
                                self.metrics["offline_queued_messages"] += 1

                        await websocket.send(json.dumps({"type": "accepted", "message_id": msg_id}))

                    else:
                        target = recipient.lower()
                        self._save_message(msg_id, user_id, target, body, ts)
                        self.metrics["total_messages_routed"] += 1

                        target_ws = self.active_connections.get(target)
                        if target_ws:
                            await target_ws.send(
                                json.dumps(
                                    {
                                        "type": "message",
                                        "message_id": msg_id,
                                        "sender_id": user_id,
                                        "recipient_id": target,
                                        "body": body,
                                        "timestamp": ts,
                                    }
                                )
                            )
                        else:
                            self.metrics["offline_queued_messages"] += 1

                        await websocket.send(json.dumps({"type": "accepted", "message_id": msg_id}))
                    continue

                if pkt_type == "ack":
                    ack_id = str(data.get("message_id", ""))
                    if ack_id and hasattr(self.store, "ack_message"):
                        try:
                            self.store.ack_message(ack_id)
                        except Exception:
                            pass
                    if self.metrics["offline_queued_messages"] > 0:
                        self.metrics["offline_queued_messages"] -= 1
                    continue

                await websocket.send(json.dumps({"type": "error", "reason": f"unknown packet type: {pkt_type}"}))

        except websockets.ConnectionClosed:
            pass
        finally:
            if user_id:
                print(f"[-] Socket closed for '{user_id}'")
                if self.active_connections.get(user_id) is websocket:
                    del self.active_connections[user_id]
                    print(f"[*] Cleaned up '{user_id}'")
                    await self._broadcast_users()

    async def start(self):
        await self.run()

    async def run(self):
        local_ip = get_local_ip()
        print("=" * 56)
        print(" CSEN 503 Real-Time Messaging Server")
        print(f" Local Browser URL : http://localhost:{self.port}")
        print(f" Phone Browser URL : http://{local_ip}:{self.port}")
        print(f" Metrics URL       : http://{local_ip}:{self.port}/metrics")
        print("=" * 56)

        async with websockets.serve(
            self.handle_client,
            self.host,
            self.port,
            process_request=self._serve_http,
            ping_interval=5,
            ping_timeout=10,
        ):
            await asyncio.Future()


def main():
    port = int(os.environ.get("PORT", "8765"))
    server = MessagingServer(host="0.0.0.0", port=port)
    asyncio.run(server.start())


if __name__ == "__main__":
    main()