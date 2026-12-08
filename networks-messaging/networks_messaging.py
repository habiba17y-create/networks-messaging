import asyncio
import os
import socket
from server.server import MessagingServer


def get_local_ipv4() -> str:
    """Detects the laptop's local Wi-Fi IPv4 address."""
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        sock.connect(("8.8.8.8", 80))
        return sock.getsockname()[0]
    except OSError:
        return "127.0.0.1"
    finally:
        sock.close()


def main():
    host = "0.0.0.0"
    port = 8765
    local_ip = get_local_ipv4()

    # Resolve path to client_web/ relative to this script
    base_dir = os.path.dirname(os.path.abspath(__file__))
    web_dir = os.path.join(base_dir, "client_web")

    print("=" * 56)
    print("CSEN 503 Real-Time Messaging Server")
    print(f"Listening on       : {host}:{port}")
    print(f"Phone Browser URL  : http://{local_ip}:{port}")
    print(f"WebSocket URL      : ws://{local_ip}:{port}")
    print(f"Live Metrics URL   : http://{local_ip}:{port}/metrics")
    print("=" * 56)

    server = MessagingServer(host=host, port=port, web_dir=web_dir, db_path=os.path.join(base_dir, "chat.db"))
    try:
        asyncio.run(server.start())
    except KeyboardInterrupt:
        print("\nServer stopped cleanly.")


if __name__ == "__main__":
    main()