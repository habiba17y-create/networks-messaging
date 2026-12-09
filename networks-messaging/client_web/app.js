// 1. Inside state = { ... }
        authenticated: false,
        isConnecting: false,
        socket: null,

// 2. At the very top of connectSocket()
    function connectSocket() {
        if (state.isConnecting) return;
        state.isConnecting = true;

// 3. Inside ws.addEventListener("open", ...) and ws.addEventListener("close", ...)
        ws.addEventListener("open", () => {
            state.isConnecting = false;
            state.reconnectAttempts = 0;
            // ... existing open code ...
        });

        ws.addEventListener("close", () => {
            state.isConnecting = false;
            state.authenticated = false;
            // ... existing close code ...
        });

// 4. In window.addEventListener("online", ...)
    window.addEventListener("online", () => {
        if (!state.manualClose && !state.isConnecting && (!state.socket || state.socket.readyState === WebSocket.CLOSED)) {
            state.reconnectAttempts = 0;
            connectSocket();
        }
    })