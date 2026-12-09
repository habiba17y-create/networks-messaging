import base64
from dataclasses import dataclass, field

import json
import struct
import time
from typing import Any, Optional, Tuple
import uuid




#Constants + Protocol Definitions


PROTOCOL_JSON = "json"
PROTOCOL_CUSTOM_FRAME = "custom_frame"
SUPPORTED_PROTOCOLS = (PROTOCOL_JSON, PROTOCOL_CUSTOM_FRAME)

#
MAGIC_BYTE = 0xA1
HEADER_STRUCT = struct.Struct("!BBBI")
HEADER_SIZE = HEADER_STRUCT.size  # 7 bytes
MAX_PAYLOAD_BYTES = 10 * 1024 * 1024  # 10 MB guard against malformed length fields



# 
TYPE_CONNECT = "connect"
TYPE_MSG = "msg"
TYPE_ACK = "ack"
TYPE_SYNC = "sync"
TYPE_ERROR = "error"
TYPE_METRICS = "metrics"
TYPE_TYPING = "typing"  # Rich message type: typing indicator (start/stop)
TYPE_TO_OPCODE = {
    TYPE_CONNECT: 0x01,
    TYPE_MSG: 0x02,
    TYPE_ACK: 0x03,
    TYPE_SYNC: 0x04,
    TYPE_ERROR: 0x05,
    TYPE_METRICS: 0x06,
    TYPE_TYPING: 0x07,

}
OPCODE_TO_TYPE = {v: k for k, v in TYPE_TO_OPCODE.items()}

# Typing indicator stored in `payload` as "start" or "stop"
TYPING_START = "start"
TYPING_STOP = "stop"
VALID_TYPING_STATES = (TYPING_START, TYPING_STOP)

class ProtocolError(Exception):
    """Raised when a message fails framing, syntax, or validation checks."""







#Normalized Message Model



@dataclass
class ChatMessage:
    """
    Canonical message representation used internally by the server and clients,
    independent of whether the wire format is JSON or Custom Framing.

    For `msg_type == "typing"`, `payload` is normalized to `"start"` or `"stop"`
    (or derived from boolean/state input).
    """

    msg_type: str
    sender: str
    recipient: str
    payload: str
    msg_id: str = field(default_factory=lambda: str(uuid.uuid4()))
    timestamp: float = field(default_factory=time.time)

    protocol: str = PROTOCOL_JSON

    def validate(self) -> None:
        if self.msg_type not in TYPE_TO_OPCODE:
            raise ProtocolError(f"Unsupported message type: {self.msg_type!r}")
        if not isinstance(self.sender, str) or not self.sender.strip():
            raise ProtocolError("Sender must be a non-empty string.")
        if not isinstance(self.recipient, str):
            raise ProtocolError("Recipient must be a string.")
        if not isinstance(self.payload, str):
            raise ProtocolError("Payload must be a string.")
        if self.msg_type == TYPE_TYPING and self.payload not in VALID_TYPING_STATES:
            raise ProtocolError(
                f"Typing payload must be 'start' or 'stop', got {self.payload!r}"
            )
        if not isinstance(self.msg_id, str) or not self.msg_id.strip():
            raise ProtocolError("msg_id must be a non-empty string.")
        if not isinstance(self.timestamp, (int, float)):
            raise ProtocolError("timestamp must be numeric.")

    def to_dict(self) -> dict[str, Any]:
        data: dict[str, Any] = {
            "protocol": self.protocol,
            "type": self.msg_type,
            "msg_id": self.msg_id,
            "sender": self.sender,
            "recipient": self.recipient,
            "timestamp": self.timestamp,
            "payload": self.payload,
        }
        if self.msg_type == TYPE_TYPING:
            data["is_typing"] = self.payload == TYPING_START
        return data


def make_typing_message(
    sender: str,
    recipient: str,
    is_typing: bool,
    protocol: str = PROTOCOL_JSON,
    msg_id: Optional[str] = None,
    timestamp: Optional[float] = None,
) -> ChatMessage:
    """Helper to construct a validated typing indicator ChatMessage."""
    msg = ChatMessage(
        msg_type=TYPE_TYPING,
        sender=sender,
        recipient=recipient,
        payload=TYPING_START if is_typing else TYPING_STOP,
        msg_id=msg_id or str(uuid.uuid4()),
        timestamp=time.time() if timestamp is None else timestamp,
        protocol=protocol,
    )
    msg.validate()
    return msg


def _normalize_typing_payload(data: dict[str, Any]) -> str:
    """
    Allow JSON typing messages to provide either `payload: "start" | "stop"`
    or `is_typing: true | false`, normalizing to `"start"` or `"stop"`.
    """
    if "is_typing" in data and isinstance(data["is_typing"], bool):
        return TYPING_START if data["is_typing"] else TYPING_STOP

    payload_val = data.get("payload")
    if isinstance(payload_val, bool):
        return TYPING_START if payload_val else TYPING_STOP
    if isinstance(payload_val, str):
        normalized = payload_val.strip().lower()
        if normalized in ("start", "typing", "true", "1"):
            return TYPING_START
        if normalized in ("stop", "idle", "false", "0"):
            return TYPING_STOP

    raise ProtocolError(f"Invalid typing indicator state: {payload_val!r}")



#Protocol 1 JSON Structured



def encode_json_message(msg: ChatMessage) -> str:
    """Serialize a ChatMessage into a compact UTF-8 JSON string."""
    msg.validate()
    envelope: dict[str, Any] = {
        "protocol": PROTOCOL_JSON,
        "type": msg.msg_type,
        "msg_id": msg.msg_id,
        "sender": msg.sender,
        "recipient": msg.recipient,
        "timestamp": float(msg.timestamp),
        "payload": msg.payload,
    }
    if msg.msg_type == TYPE_TYPING:
        envelope["is_typing"] = msg.payload == TYPING_START

    return json.dumps(envelope, separators=(",", ":"), ensure_ascii=False)

def decode_json_message(raw_text: str) -> ChatMessage:
    """Parse and validate a JSON message string into a ChatMessage."""
    if not isinstance(raw_text, str) or not raw_text.strip():
        raise ProtocolError("Empty JSON message received.")

    try:
        data = json.loads(raw_text)
    except json.JSONDecodeError as exc:
        raise ProtocolError(f"Malformed JSON: {exc}") from exc

    if not isinstance(data, dict):
        raise ProtocolError("JSON root must be an object.")

    required_fields = ("type", "msg_id", "sender", "recipient", "timestamp")
    for field_name in required_fields:
        if field_name not in data:
            raise ProtocolError(f"Missing required JSON field: {field_name!r}")

    msg_type = data["type"]
    if msg_type not in TYPE_TO_OPCODE:
        raise ProtocolError(f"Unknown message type: {msg_type!r}")

    if msg_type == TYPE_TYPING:
        payload_value = _normalize_typing_payload(data)
    else:
        if "payload" not in data or not isinstance(data["payload"], str):
            raise ProtocolError("Payload field must be a string.")
        payload_value = data["payload"]

    chat_msg = ChatMessage(
        msg_type=msg_type,
        sender=str(data["sender"]),
        recipient=str(data["recipient"]),
        payload=payload_value,
        msg_id=str(data["msg_id"]),
        timestamp=float(data["timestamp"]),
        protocol=PROTOCOL_JSON,
    )
    chat_msg.validate()
    return chat_msg


#Protocol 2 Custom Binary-Framed 

def encode_custom_frame(msg: ChatMessage) -> bytes:
    """
    Encode a ChatMessage into a custom binary frame:
      [1B magic][1B opcode][1B flags][4B big-endian length][UTF-8 body]

    Body encoding format (pipe-delimited UTF-8):
      <msg_id>|<sender>|<recipient>|<timestamp>|<payload>
    """
    msg.validate()
    opcode = TYPE_TO_OPCODE[msg.msg_type]
    flags = 0

    def _escape(s: str) -> str:
        return s.replace("\\", "\\\\").replace("|", "\\|")

    body_str = "|".join(
        [
            _escape(msg.msg_id),
            _escape(msg.sender),
            _escape(msg.recipient),
            f"{float(msg.timestamp):.6f}",
            _escape(msg.payload),
        ]
    )
    body_bytes = body_str.encode("utf-8")

    if len(body_bytes) > MAX_PAYLOAD_BYTES:
        raise ProtocolError("Frame payload exceeds maximum allowed size.")

    header = HEADER_STRUCT.pack(MAGIC_BYTE, opcode, flags, len(body_bytes))
    return header + body_bytes


def _split_unescaped_pipes(text: str, expected_parts: int) -> list[str]:
    """Split a string on unescaped '|' characters, respecting '\\|' and '\\\\'."""
    parts: list[str] = []
    current: list[str] = []
    i = 0
    n = len(text)

    while i < n:
        ch = text[i]
        if ch == "\\" and i + 1 < n:
            nxt = text[i + 1]
            if nxt in ("\\", "|"):
                current.append(nxt)
                i += 2
                continue
        if ch == "|":
            parts.append("".join(current))
            current = []
            i += 1
            continue
        current.append(ch)
        i += 1

    parts.append("".join(current))
    if len(parts) != expected_parts:
        raise ProtocolError(
            f"Invalid custom frame body: expected {expected_parts} fields, got {len(parts)}."
        )
    return parts


def decode_custom_frame_from_buffer(
    buffer: bytes,
) -> Tuple[Optional[ChatMessage], bytes]:
    """
    Attempt to extract ONE complete custom frame from `buffer`.
    Returns (ChatMessage, remaining_buffer) if a full frame is present,
    or (None, buffer) if more bytes are needed from the socket stream.
    """
    if not isinstance(buffer, (bytes, bytearray)):
        raise ProtocolError("Buffer must be bytes.")

    buf = bytes(buffer)
    if len(buf) < HEADER_SIZE:
        return None, buf

    magic, opcode, _flags, body_len = HEADER_STRUCT.unpack_from(buf, 0)

    if magic != MAGIC_BYTE:
        raise ProtocolError(
            f"Invalid magic byte: expected 0x{MAGIC_BYTE:02X}, got 0x{magic:02X}"
        )

    if body_len > MAX_PAYLOAD_BYTES:
        raise ProtocolError(f"Frame length {body_len} exceeds limit {MAX_PAYLOAD_BYTES}.")

    total_frame_size = HEADER_SIZE + body_len
    if len(buf) < total_frame_size:
        return None, buf

    if opcode not in OPCODE_TO_TYPE:
        raise ProtocolError(f"Unknown opcode: 0x{opcode:02X}")

    msg_type = OPCODE_TO_TYPE[opcode]
    body_bytes = buf[HEADER_SIZE:total_frame_size]
    remaining_buf = buf[total_frame_size:]

    try:
        body_str = body_bytes.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise ProtocolError(f"Invalid UTF-8 in custom frame body: {exc}") from exc

    msg_id, sender, recipient, ts_str, payload_val = _split_unescaped_pipes(body_str, 5)

    try:
        timestamp = float(ts_str)
    except ValueError as exc:
        raise ProtocolError(f"Invalid timestamp in custom frame: {ts_str!r}") from exc

    chat_msg = ChatMessage(
        msg_type=msg_type,
        sender=sender,
        recipient=recipient,
        payload=payload_val,
        msg_id=msg_id,
        timestamp=timestamp,
        protocol=PROTOCOL_CUSTOM_FRAME,
    )
    chat_msg.validate()
    return chat_msg, remaining_buf

#Unified Protocol Dispatcher used in server.py



def encode_message(
    msg: ChatMessage,
    protocol: Optional[str] = None,
  
) -> str | bytes:
    """Encode a ChatMessage using the specified (or message-default) protocol."""
    target_proto = protocol or msg.protocol
    if target_proto == PROTOCOL_JSON:
        return encode_json_message(msg, encryption_key=encryption_key)
    if target_proto == PROTOCOL_CUSTOM_FRAME:
        return encode_custom_frame(msg, encryption_key=encryption_key)
    raise ProtocolError(f"Unsupported protocol: {target_proto!r}")


def decode_message(
    raw_data: str | bytes,
    protocol: str,
    encryption_key: Optional[bytes] = None,
) -> Tuple[Optional[ChatMessage], str | bytes]:
    """
    Decode incoming data according to `protocol`.
    For custom_frame, returns (message, remaining_bytes_buffer).
    For json, returns (message, "") when decoded.
    """
    if protocol == PROTOCOL_JSON:
        raw_str = raw_data.decode("utf-8") if isinstance(raw_data, bytes) else raw_data
        decoded = decode_json_message(raw_str)
        return decoded, ""

    if protocol == PROTOCOL_CUSTOM_FRAME:
        raw_bytes = raw_data.encode("utf-8") if isinstance(raw_data, str) else bytes(raw_data)
        return decode_custom_frame_from_buffer(raw_bytes)

    raise ProtocolError(f"Unsupported protocol: {protocol!r}")