import asyncio
from collections import defaultdict
from http import HTTPStatus
import json
import mimetypes
from pathlib import Path
import socket
import time
from typing import Optional

from websockets.asyncio.server import ServerConnection, serve
from websockets.exceptions import ConnectionClosed

from server.protocols import (
    ChatMessage,
    PROTOCOL_CUSTOM_FRAME,
    PROTOCOL_JSON,
    ProtocolError,
    SUPPORTED_PROTOCOLS,
    TYPE_ACK,
    TYPE_CONNECT,
    TYPE_ERROR,
    TYPE_METRICS,
    TYPE_MSG,
    TYPE_SYNC,
    TYPE_TYPING,
    TYPING_START,
    decode_message,
    encode_message,
)


def get_local_ipv4() -> str:
    """Best-effort detection of the laptop's local Wi-Fi / LAN IPv4 address."""
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
            sock.connect(("8.8.8.8", 80))
            return sock.getsockname()[0]
    except OSError:
        return "127.0.0.1"


class MessagingServer:
    """
    Real-time client-server messaging server supporting:
      - Serving static mobile-friendly web client files over HTTP on the same port
      - Bi-directional WebSocket routing across multiple simultaneous clients
      - Two application-layer protocols ('json' and 'custom_frame')
      - Real-time typing indicators ('typing') forwarded without offline queuing
      - Offline message queuing & message_id deduplication
      - Graceful disconnect cleanup & live server metrics
    """

    def __init__(
        self,
        host: str = "0.0.0.0",
        port: int = 8765,
        web_dir: str = "client_web",
        default_protocol: str = PROTOCOL_JSON,
    ) -> None:
        if default_protocol not in SUPPORTED_PROTOCOLS:
            raise ValueError(f"Unsupported default protocol: {default_protocol!r}")

        self.host = host
        self.port = port
        self.web_dir = self._resolve_web_dir(web_dir)
        self.default_protocol = default_protocol

        # Active user sessions: { user_id: ServerConnection }
        self.active_clients: dict[str, ServerConnection] = {}
        # Reverse lookup: { connection: user_id }
        self.connection_users: dict[ServerConnection, str] = {}
        # Per-connection active protocol mode: { connection: protocol_name }
        self.connection_protocols: dict[ServerConnection, str] = {}
        # Per-connection partial byte buffer for 'custom_frame' stream decoding
        self.connection_buffers: dict[ServerConnection, bytes] = defaultdict(bytes)

        # Offline mailbox: { recipient_user_id: [ChatMessage, ...] }
        self.offline_queues: dict[str, list[ChatMessage]] = defaultdict(list)
        # Deduplication tracking for seen message IDs
        self.seen_message_ids: set[str] = set()
        # Known user IDs seen so far
        self.known_users: set[str] = set()

        # Real-time server metrics
        self.started_at: float = time.time()
        self.total_messages_routed: int = 0
        self.total_bytes_transferred: int = 0
        self.total_reconnects: int = 0
        self.total_disconnects: int = 0
        self.total_errors: int = 0

    def _resolve_web_dir(self, web_dir: str) -> Path:
        """Resolve client_web relative to current working directory or project root."""
        candidate = Path(web_dir)
        if candidate.is_dir():
            return candidate.resolve()
        project_root = Path(__file__).resolve().parent.parent
        fallback = project_root / web_dir
        return fallback.resolve()

    def _record_bytes(self, data: str | bytes) -> None:
        if isinstance(data, bytes):
            self.total_bytes_transferred += len(data)
        else:
            self.total_bytes_transferred += len(data.encode("utf-8"))

    def get_metrics_snapshot(self) -> dict[str, object]:
        uptime = max(time.time() - self.started_at, 0.001)
        queued_messages = sum(len(q) for q in self.offline_queues.values())
        return {
            "uptime_sec": round(uptime, 2),
            "active_clients": len(self.active_clients),
            "known_users": sorted(self.known_users),
            "total_messages_routed": self.total_messages_routed,
            "messages_per_sec": round(self.total_messages_routed / uptime, 2),
            "total_bytes_transferred": self.total_bytes_transferred,
            "bytes_per_sec": round(self.total_bytes_transferred / uptime, 2),
            "queued_offline_messages": queued_messages,
            "total_reconnects": self.total_reconnects,
            "total_disconnects": self.total_disconnects,
            "total_errors": self.total_errors,
        }

    # -----------------------------------------------------------------
    # HTTP Request Hook (Serves client_web/ over local Wi-Fi)
    # -----------------------------------------------------------------

    def process_request(self, connection: ServerConnection, request):
        """
        If a browser visits http://<laptop-ip>:<port>/ over HTTP (not a WebSocket
        upgrade), serve files from client_web/ so mobile phones can load the UI.
        Return None for WebSocket upgrade requests so the handshake proceeds.
        """
        upgrade_header = (request.headers.get("Upgrade") or "").lower()
        if upgrade_header == "websocket":
            return None

        req_path = request.path.split("?", 1)[0]
        if req_path in ("", "/"):
            rel_path = "index.html"
        else:
            rel_path = req_path.lstrip("/")

        target_file = (self.web_dir / rel_path).resolve()
        # Prevent path traversal outside web_dir
        if self.web_dir not in target_file.parents and target_file != self.web_dir:
            return connection.respond(HTTPStatus.FORBIDDEN, "Forbidden\n")

        if not target_file.is_file():
            return connection.respond(HTTPStatus.NOT_FOUND, "Not Found\n")

        content_type, _ = mimetypes.guess_type(str(target_file))
        if not content_type:
            content_type = "application/octet-stream"

        body_bytes = target_file.read_bytes()
        headers = connection.response_headers
        headers["Content-Type"] = f"{content_type}; charset=utf-8" if content_type.startswith("text/") or content_type == "application/javascript" else content_type
        headers["Cache-Control"] = "no-cache"
        return connection.respond(HTTPStatus.OK, body_bytes)

    # -----------------------------------------------------------------
    # Outbound Helpers
    # -----------------------------------------------------------------

    async def _send_to_connection(
        self,
        conn: ServerConnection,
        msg: ChatMessage,
        protocol: Optional[str] = None,
    ) -> bool:
        """Encode and send a ChatMessage over a single WebSocket connection."""
        target_proto = protocol or self.connection_protocols.get(conn, self.default_protocol)
        encoded = encode_message(msg, protocol=target_proto)
        try:
            await conn.send(encoded)
            self._record_bytes(encoded)
            return True
        except ConnectionClosed:
            return False
        except Exception as exc:
            self.total_errors += 1
            print(f"[Send Error] Failed sending to client: {exc}")
            return False

    async def _send_error(
        self,
        conn: ServerConnection,
        recipient_id: str,
        error_text: str,
        protocol: Optional[str] = None,
    ) -> None:
        self.total_errors += 1
        err_msg = ChatMessage(
            msg_type=TYPE_ERROR,
            sender="server",
            recipient=recipient_id,
            payload=error_text,
            protocol=protocol or self.connection_protocols.get(conn, self.default_protocol),
        )
        await self._send_to_connection(conn, err_msg, protocol=err_msg.protocol)

    async def _flush_offline_queue(self, user_id: str, conn: ServerConnection) -> None:
        """Deliver any messages queued while `user_id` was offline."""
        queued = self.offline_queues.pop(user_id, [])
        if not queued:
            return

        print(f"[Offline Sync] Flushing {len(queued)} queued message(s) to '{user_id}'.")
        remaining: list[ChatMessage] = []
        for queued_msg in queued:
            sync_msg = ChatMessage(
                msg_type=TYPE_SYNC,
                sender=queued_msg.sender,
                recipient=user_id,
                payload=queued_msg.payload,
                msg_id=queued_msg.msg_id,
                timestamp=queued_msg.timestamp,
                protocol=self.connection_protocols.get(conn, self.default_protocol),
            )
            sent = await self._send_to_connection(conn, sync_msg)
            if not sent:
                remaining.append(queued_msg)

        if remaining:
            self.offline_queues[user_id].extend(remaining)

    # -----------------------------------------------------------------
    # Message Routing & Typing Indicator Handling
    # -----------------------------------------------------------------

    async def handle_decoded_message(
        self,
        conn: ServerConnection,
        msg: ChatMessage,
        active_proto: str,
    ) -> None:
        """Route a validated ChatMessage based on its msg_type."""
        sender_id = msg.sender.strip()
        self.known_users.add(sender_id)

        # Register / re-attach user session on connect or first message
        is_new_or_reconnect = sender_id not in self.active_clients or self.active_clients[sender_id] is not conn
        if msg.msg_type == TYPE_CONNECT or is_new_or_reconnect:
            previous_conn = self.active_clients.get(sender_id)
            if previous_conn is not None and previous_conn is not conn:
                self.total_reconnects += 1
                self.connection_users.pop(previous_conn, None)

            self.active_clients[sender_id] = conn
            self.connection_users[conn] = sender_id
            self.connection_protocols[conn] = active_proto
            print(f"[Session] User '{sender_id}' active on protocol '{active_proto}'.")

            if msg.msg_type == TYPE_CONNECT:
                ack = ChatMessage(
                    msg_type=TYPE_ACK,
                    sender="server",
                    recipient=sender_id,
                    payload=f"Connected as {sender_id} ({active_proto})",
                    msg_id=msg.msg_id,
                    protocol=active_proto,
                )
                await self._send_to_connection(conn, ack, protocol=active_proto)

            # Flush any messages buffered while this user was offline
            await self._flush_offline_queue(sender_id, conn)

            if msg.msg_type == TYPE_CONNECT:
                return

        # 1. Real-time typing indicators (ephemeral: forward live, never queue offline)
        if msg.msg_type == TYPE_TYPING:
            is_typing = msg.payload == TYPING_START
            target_conn = self.active_clients.get(msg.recipient)
            if target_conn is not None:
                await self._send_to_connection(target_conn, msg)
            print(
                f"[Typing] {sender_id} -> {msg.recipient}: "
                f"{'start' if is_typing else 'stop'} ({msg.payload})"
            )
            return

        # 2. On-demand metrics request
        if msg.msg_type == TYPE_METRICS:
            metrics_msg = ChatMessage(
                msg_type=TYPE_METRICS,
                sender="server",
                recipient=sender_id,
                payload=json.dumps(self.get_metrics_snapshot()),
                msg_id=msg.msg_id,
                protocol=active_proto,
            )
            await self._send_to_connection(conn, metrics_msg, protocol=active_proto)
            return

        # 3. Deduplicate chat messages by msg_id
        if msg.msg_id in self.seen_message_ids:
            print(f"[Dedup] Ignored duplicate msg_id={msg.msg_id} from '{sender_id}'.")
            return
        self.seen_message_ids.add(msg.msg_id)

        # 4. Direct or broadcast chat message routing
        if msg.msg_type == TYPE_MSG:
            self.total_messages_routed += 1
            recipient_id = msg.recipient.strip()

            if recipient_id in ("*", "all", "broadcast"):
                delivered_any = False
                for uid, target_conn in list(self.active_clients.items()):
                    if uid != sender_id:
                        ok = await self._send_to_connection(target_conn, msg)
                        delivered_any = delivered_any or ok
                if not delivered_any:
                    print(f"[Broadcast] No other active clients to receive msg_id={msg.msg_id}.")
            else:
                target_conn = self.active_clients.get(recipient_id)
                if target_conn is not None:
                    sent = await self._send_to_connection(target_conn, msg)
                    if not sent:
                        # Target dropped right as message arrived -> queue offline
                        self.active_clients.pop(recipient_id, None)
                        self.offline_queues[recipient_id].append(msg)
                        print(f"[Queued] Recipient '{recipient_id}' disconnected; queued msg_id={msg.msg_id}.")
                else:
                    self.offline_queues[recipient_id].append(msg)
                    print(f"[Queued] Recipient '{recipient_id}' offline; queued msg_id={msg.msg_id}.")

            # Send delivery confirmation ACK back to sender
            ack = ChatMessage(
                msg_type=TYPE_ACK,
                sender="server",
                recipient=sender_id,
                payload="delivered_or_queued",
                msg_id=msg.msg_id,
                protocol=active_proto,
            )
            await self._send_to_connection(conn, ack, protocol=active_proto)

    # -----------------------------------------------------------------
    # Connection Lifecycle Loop
    # -----------------------------------------------------------------

    async def _detect_and_decode(
        self,
        conn: ServerConnection,
        raw_frame: str | bytes,
    ) -> list[tuple[ChatMessage, str]]:
        """
        Decode incoming WebSocket data supporting both 'json' (str) and
        'custom_frame' (bytes), extracting all complete frames in the buffer.
        """
        decoded_items: list[tuple[ChatMessage, str]] = []

        if isinstance(raw_frame, str):
            self._record_bytes(raw_frame)
            stripped = raw_frame.strip()
            # Optional protocol switch command from client: {"type":"set_protocol","protocol":"custom_frame"}
            if stripped.startswith("{"):
                try:
                    maybe_obj = json.loads(stripped)
                    if isinstance(maybe_obj, dict) and maybe_obj.get("type") == "set_protocol":
                        requested = maybe_obj.get("protocol")
                        if requested in SUPPORTED_PROTOCOLS:
                            self.connection_protocols[conn] = requested
                            self.connection_buffers[conn] = b""
                            print(f"[Protocol] Client switched to '{requested}'.")
                        else:
                            await self._send_error(
                                conn,
                                self.connection_users.get(conn, "unknown"),
                                f"Unsupported protocol: {requested!r}",
                                protocol=PROTOCOL_JSON,
                            )
                        return []
                except json.JSONDecodeError:
                    pass

            msg, _ = decode_message(raw_frame, PROTOCOL_JSON)
            if msg is not None:
                decoded_items.append((msg, PROTOCOL_JSON))
            return decoded_items

        # Binary frame -> custom_frame protocol with stream buffer reassembly
        self._record_bytes(raw_frame)
        self.connection_buffers[conn] += raw_frame

        while True:
            msg, rem = decode_message(self.connection_buffers[conn], PROTOCOL_CUSTOM_FRAME)
            self.connection_buffers[conn] = bytes(rem) if isinstance(rem, (bytes, bytearray)) else b""
            if msg is None:
                break
            decoded_items.append((msg, PROTOCOL_CUSTOM_FRAME))

        return decoded_items

    async def handle_client(self, websocket: ServerConnection) -> None:
        peer = websocket.remote_address
        print(f"[Connect] Socket opened from {peer}")
        self.connection_protocols[websocket] = self.default_protocol
        self.connection_buffers[websocket] = b""

        try:
            async for raw_frame in websocket:
                try:
                    items = await self._detect_and_decode(websocket, raw_frame)
                    for decoded_msg, proto_used in items:
                        await self.handle_decoded_message(websocket, decoded_msg, proto_used)
                except ProtocolError as exc:
                    user_id = self.connection_users.get(websocket, "unknown")
                    print(f"[ProtocolError] From '{user_id}' ({peer}): {exc}")
                    await self._send_error(websocket, user_id, str(exc))
                except Exception as exc:
                    user_id = self.connection_users.get(websocket, "unknown")
                    print(f"[Handler Error] From '{user_id}' ({peer}): {exc}")
                    await self._send_error(websocket, user_id, "Internal message processing error.")
        except ConnectionClosed as exc:
            print(f"[Disconnect] Socket closed ({peer}): code={exc.code} reason={exc.reason}")
        except Exception as exc:
            print(f"[Connection Exception] ({peer}): {exc}")
        finally:
            self.total_disconnects += 1
            user_id = self.connection_users.pop(websocket, None)
            self.connection_protocols.pop(websocket, None)
            self.connection_buffers.pop(websocket, None)
            if user_id and self.active_clients.get(user_id) is websocket:
                self.active_clients.pop(user_id, None)
                print(f"[Session Ended] User '{user_id}' is now offline.")

    async def _periodic_metrics_logger(self, interval_sec: float = 15.0) -> None:
        while True:
            await asyncio.sleep(interval_sec)
            snap = self.get_metrics_snapshot()
            print(
                f"[Metrics] active={snap['active_clients']} | "
                f"routed={snap['total_messages_routed']} | "
                f"msg/s={snap['messages_per_sec']} | "
                f"bytes={snap['total_bytes_transferred']} | "
                f"queued={snap['queued_offline_messages']}"
            )

    async def start(self) -> None:
        local_ip = get_local_ipv4()
        print("=" * 60)
        print("CSEN 503 Real-Time Messaging Server Starting")
        print(f"  Bind Address : {self.host}:{self.port}")
        print(f"  Local Wi-Fi  : http://{local_ip}:{self.port}/  (ws://{local_ip}:{self.port}/)")
        print(f"  Web Root     : {self.web_dir}")
        print("=" * 60)

        metrics_task = asyncio.create_task(self._periodic_metrics_logger())
        try:
            async with serve(
                self.handle_client,
                self.host,
                self.port,
                process_request=self.process_request,
            ):
                await asyncio.Future()  # Run until stopped in Visual Studio / Ctrl+C
        finally:
            metrics_task.cancel()


def main() -> None:
    server = MessagingServer(
        host="0.0.0.0",
        port=8765,
        web_dir="client_web",
        default_protocol=PROTOCOL_JSON,
    )
    asyncio.run(server.start())


if __name__ == "__main__":
    main()