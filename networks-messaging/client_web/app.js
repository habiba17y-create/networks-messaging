(() => {
    const DEFAULT_PORT = 8765;
    const host = window.location.hostname || "localhost";
    const defaultWsUrl = `ws://${host}:${DEFAULT_PORT}`;

    const state = {
        username: localStorage.getItem("csen503_user") || "alice",
        password: localStorage.getItem("csen503_pass") || "1234",
        authMode: localStorage.getItem("csen503_auth_mode") || "register", // "register" | "login"
        activeTarget: localStorage.getItem("csen503_target") || "bob",
        mode: localStorage.getItem("csen503_mode") || "direct", // "direct" | "group"
        protocol: localStorage.getItem("csen503_protocol") || "json",
        wsUrl: localStorage.getItem("csen503_ws_url") || defaultWsUrl,
        encrypt: localStorage.getItem("csen503_encrypt") === "true",
        authenticated: false,
        socket: null,
        manualClose: false,
        reconnectTimer: null,
        reconnectAttempts: 0,
        seenMessageIds: new Set(),
        threads: {
            "dm:bob": [],
            "room:all": [],
        },
        unreadCounts: {},
    };

    const els = {
        connectionBadge: document.getElementById("connectionBadge"),
        reconnectBtn: document.getElementById("reconnectBtn"),
        toggleSettingsBtn: document.getElementById("toggleSettingsBtn"),
        settingsPanel: document.getElementById("settingsPanel"),
        usernameInput: document.getElementById("usernameInput"),
        passwordInput: document.getElementById("passwordInput"),
        authModeSelect: document.getElementById("authModeSelect"),
        targetInput: document.getElementById("targetInput"),
        chatModeSelect: document.getElementById("chatModeSelect"),
        protocolSelect: document.getElementById("protocolSelect"),
        wsUrlInput: document.getElementById("wsUrlInput"),
        encryptToggle: document.getElementById("encryptToggle"),
        applySessionBtn: document.getElementById("applySessionBtn"),
        simulateBtn: document.getElementById("simulateBtn"),
        activeUserLabel: document.getElementById("activeUserLabel"),
        conversationList: document.getElementById("conversationList"),
        activeThreadTitle: document.getElementById("activeThreadTitle"),
        threadMeta: document.getElementById("threadMeta"),
        clearThreadBtn: document.getElementById("clearThreadBtn"),
        messagesList: document.getElementById("messagesList"),
        messageForm: document.getElementById("messageForm"),
        messageInput: document.getElementById("messageInput"),
    };

    function generateMsgId() {
        if (window.crypto && typeof window.crypto.randomUUID === "function") {
            return window.crypto.randomUUID();
        }
        return `msg-${Date.now()}-${Math.random().toString(36).slice(2, 9)}`;
    }

    function getThreadKey(mode, peerOrRoom) {
        const clean = (peerOrRoom || "all").trim().toLowerCase();
        if (mode === "group" || clean === "all") return "room:all";
        return `dm:${clean}`;
    }

    function ensureThread(threadKey) {
        if (!state.threads[threadKey]) {
            state.threads[threadKey] = [];
        }
        if (typeof state.unreadCounts[threadKey] !== "number") {
            state.unreadCounts[threadKey] = 0;
        }
    }

    function formatTime(isoOrEpoch) {
        if (!isoOrEpoch) return "";
        const val = typeof isoOrEpoch === "number" ? isoOrEpoch * 1000 : isoOrEpoch;
        const date = new Date(val);
        if (Number.isNaN(date.getTime())) return "";
        return date.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", second: "2-digit" });
    }

    function setStatus(kind, label) {
        els.connectionBadge.className = `status-badge status-${kind}`;
        els.connectionBadge.textContent = label;
    }

    function persistPrefs() {
        localStorage.setItem("csen503_user", state.username);
        localStorage.setItem("csen503_pass", state.password);
        localStorage.setItem("csen503_auth_mode", state.authMode);
        localStorage.setItem("csen503_target", state.activeTarget);
        localStorage.setItem("csen503_mode", state.mode);
        localStorage.setItem("csen503_protocol", state.protocol);
        localStorage.setItem("csen503_ws_url", state.wsUrl);
        localStorage.setItem("csen503_encrypt", String(state.encrypt));
    }

    function syncInputsFromState() {
        els.usernameInput.value = state.username;
        els.passwordInput.value = state.password;
        els.authModeSelect.value = state.authMode;
        els.targetInput.value = state.activeTarget;
        els.chatModeSelect.value = state.mode;
        els.protocolSelect.value = state.protocol;
        els.wsUrlInput.value = state.wsUrl;
        els.encryptToggle.checked = state.encrypt;
        els.activeUserLabel.textContent = `as @${state.username}`;
    }

    function appendMessage(entry, options = {}) {
        const { scroll = true } = options;
        const msgId = entry.msg_id || generateMsgId();

        if (state.seenMessageIds.has(msgId)) {
            return;
        }
        state.seenMessageIds.add(msgId);

        const threadKey = entry.threadKey || getThreadKey(state.mode, state.activeTarget);
        ensureThread(threadKey);

        const normalized = {
            msg_id: msgId,
            threadKey,
            sender: entry.sender || "system",
            recipient: entry.recipient || "",
            text: entry.text ?? "",
            direction: entry.direction || "incoming",
            protocol: entry.protocol || state.protocol,
            encrypted: Boolean(entry.encrypted),
            status: entry.status || (entry.direction === "outgoing" ? "sent" : "delivered"),
            timestamp: entry.timestamp || new Date().toISOString(),
        };

        state.threads[threadKey].push(normalized);

        const currentThreadKey = getThreadKey(state.mode, state.activeTarget);
        if (threadKey !== currentThreadKey && normalized.direction === "incoming") {
            state.unreadCounts[threadKey] = (state.unreadCounts[threadKey] || 0) + 1;
            renderConversations();
            return;
        }

        if (threadKey === currentThreadKey) {
            renderMessageNode(normalized);
            updateThreadHeader();
            if (scroll) {
                els.messagesList.scrollTop = els.messagesList.scrollHeight;
            }
        }
        renderConversations();
    }

    function renderMessageNode(msg) {
        const row = document.createElement("div");
        row.className = `msg-row ${msg.direction}`;
        row.dataset.msgId = msg.msg_id;

        const bubble = document.createElement("div");
        bubble.className = "msg-bubble";
        bubble.textContent = msg.text;

        const meta = document.createElement("div");
        meta.className = "msg-meta";
        const parts = [];
        if (msg.direction === "incoming") parts.push(`@${msg.sender}`);
        if (msg.direction === "outgoing") parts.push(msg.status);
        if (msg.encrypted) parts.push("encrypted");
        parts.push(msg.protocol);
        parts.push(formatTime(msg.timestamp));
        meta.textContent = parts.filter(Boolean).join(" · ");

        row.appendChild(bubble);
        if (msg.direction !== "system") {
            row.appendChild(meta);
        }
        els.messagesList.appendChild(row);
    }

    function renderActiveThread() {
        const threadKey = getThreadKey(state.mode, state.activeTarget);
        ensureThread(threadKey);
        state.unreadCounts[threadKey] = 0;

        els.messagesList.innerHTML = "";
        for (const msg of state.threads[threadKey]) {
            renderMessageNode(msg);
        }
        updateThreadHeader();
        renderConversations();
        els.messagesList.scrollTop = els.messagesList.scrollHeight;
    }

    function updateThreadHeader() {
        const threadKey = getThreadKey(state.mode, state.activeTarget);
        const count = (state.threads[threadKey] || []).length;
        els.activeThreadTitle.textContent =
            state.mode === "group" ? "Broadcast #ALL" : `Chat with @${state.activeTarget}`;
        els.threadMeta.textContent = `Protocol: ${state.protocol} · ${count} message${count === 1 ? "" : "s"}`;
    }

    function renderConversations() {
        const keys = Object.keys(state.threads);
        const activeKey = getThreadKey(state.mode, state.activeTarget);
        els.conversationList.innerHTML = "";

        for (const key of keys) {
            const btn = document.createElement("button");
            btn.type = "button";
            btn.className = `conv-pill ${key === activeKey ? "active" : ""}`;
            btn.setAttribute("role", "tab");
            btn.setAttribute("aria-selected", String(key === activeKey));

            const label = document.createElement("span");
            if (key.startsWith("room:")) {
                label.textContent = "#ALL (Broadcast)";
            } else {
                label.textContent = `@${key.slice(3)}`;
            }
            btn.appendChild(label);

            const unread = state.unreadCounts[key] || 0;
            if (unread > 0 && key !== activeKey) {
                const badge = document.createElement("span");
                badge.className = "unread-dot";
                badge.textContent = String(unread);
                btn.appendChild(badge);
            }

            btn.addEventListener("click", () => {
                if (key.startsWith("room:")) {
                    state.mode = "group";
                    state.activeTarget = "ALL";
                } else {
                    state.mode = "direct";
                    state.activeTarget = key.slice(3);
                }
                els.targetInput.value = state.activeTarget;
                els.chatModeSelect.value = state.mode;
                persistPrefs();
                renderActiveThread();
            });

            els.conversationList.appendChild(btn);
        }
    }

    function markMessageStatus(msgId, newStatus) {
        if (!msgId) return;
        for (const list of Object.values(state.threads)) {
            for (const m of list) {
                if (m.msg_id === msgId) {
                    m.status = newStatus;
                }
            }
        }
        const row = els.messagesList.querySelector(`[data-msg-id="${CSS.escape(msgId)}"] .msg-meta`);
        if (row) {
            row.textContent = row.textContent.replace(/\b(sending|sent|saved)\b/, newStatus);
        }
    }

    function handleIncomingPayload(rawData) {
        let packet;
        try {
            packet = typeof rawData === "string" ? JSON.parse(rawData) : rawData;
        } catch {
            appendMessage({ direction: "system", text: String(rawData) });
            return;
        }

        if (!packet || typeof packet !== "object") return;

        // 1. Login / Registration responses from server.py
        if (packet.type === "auth_ok") {
            state.authenticated = true;
            state.username = packet.user_id || state.username;
            // Switch future auto-reconnects to "login" since account now exists
            state.authMode = "login";
            persistPrefs();
            syncInputsFromState();
            setStatus("connected", `Logged in (@${state.username})`);
            appendMessage({
                direction: "system",
                text: `Authenticated as @${state.username}.`,
            });
            return;
        }

        if (packet.type === "auth_error") {
            // If register failed because username already exists, retry automatically as login
            if (packet.reason === "username already taken" && state.authMode === "register" && state.socket?.readyState === WebSocket.OPEN) {
                state.authMode = "login";
                persistPrefs();
                syncInputsFromState();
                state.socket.send(JSON.stringify({
                    type: "login",
                    user_id: state.username,
                    password: state.password,
                }));
                return;
            }
            setStatus("disconnected", "Auth Failed");
            appendMessage({
                direction: "system",
                text: `Login error: ${packet.reason}`,
            });
            return;
        }

        // 2. Registered user directory from server.py
        if (packet.type === "users" && Array.isArray(packet.users)) {
            for (const u of packet.users) {
                if (u && u.toLowerCase() !== state.username.toLowerCase()) {
                    ensureThread(`dm:${u.toLowerCase()}`);
                }
            }
            renderConversations();
            return;
        }

        // 3. Offline history sync upon login
        if (packet.type === "history" && Array.isArray(packet.messages)) {
            for (const item of packet.messages) {
                handleIncomingPayload({ ...item, type: "message" });
            }
            return;
        }

        // 4. Server disk-save confirmation
        if (packet.type === "accepted" && packet.message_id) {
            markMessageStatus(packet.message_id, "saved");
            return;
        }

        // 5. Errors
        if (packet.type === "error") {
            appendMessage({
                direction: "system",
                text: `Server error: ${packet.reason || JSON.stringify(packet)}`,
            });
            return;
        }

        // 6. Chat message from server.py (uses sender_id, recipient_id, body, message_id)
        if (packet.type === "message") {
            const sender = packet.sender_id || packet.sender || "peer";
            const recipient = packet.recipient_id || packet.recipient || "";
            const isSelf = sender.toLowerCase() === state.username.toLowerCase();
            const isBroadcast = recipient.toUpperCase() === "ALL";
            const peer = isBroadcast ? "all" : isSelf ? recipient : sender;
            const threadKey = getThreadKey(isBroadcast ? "group" : "direct", peer);
            const msgId = packet.message_id || packet.msg_id || generateMsgId();

            // Send delivery ack back to server.py if we are the recipient
            if (!isSelf && state.socket?.readyState === WebSocket.OPEN) {
                state.socket.send(JSON.stringify({ type: "ack", message_id: msgId }));
            }

            appendMessage({
                msg_id: msgId,
                threadKey,
                sender,
                recipient,
                text: packet.body ?? packet.payload ?? "",
                direction: isSelf ? "outgoing" : "incoming",
                protocol: state.protocol,
                timestamp: packet.timestamp,
            });
        }
    }

    function scheduleReconnect() {
        if (state.manualClose) return;
        if (state.reconnectTimer) clearTimeout(state.reconnectTimer);

        state.reconnectAttempts += 1;
        const delayMs = Math.min(1000 * Math.pow(1.5, state.reconnectAttempts - 1), 8000);
        setStatus("reconnecting", `Reconnecting (${Math.round(delayMs / 1000)}s)...`);

        state.reconnectTimer = setTimeout(() => {
            connectSocket();
        }, delayMs);
    }

    function connectSocket() {
        if (state.reconnectTimer) {
            clearTimeout(state.reconnectTimer);
            state.reconnectTimer = null;
        }

        if (state.socket && (state.socket.readyState === WebSocket.OPEN || state.socket.readyState === WebSocket.CONNECTING)) {
            state.manualClose = true;
            state.socket.close();
        }

        state.manualClose = false;
        state.authenticated = false;
        setStatus("reconnecting", "Connecting...");

        let ws;
        try {
            ws = new WebSocket(state.wsUrl);
        } catch {
            setStatus("disconnected", "Invalid URL");
            scheduleReconnect();
            return;
        }

        state.socket = ws;

        ws.addEventListener("open", () => {
            state.reconnectAttempts = 0;
            setStatus("reconnecting", "Authenticating...");

            // Send exact packet expected by server.py: {"type": "register"|"login", "user_id": ..., "password": ...}
            ws.send(JSON.stringify({
                type: state.authMode,
                user_id: state.username,
                password: state.password,
            }));
        });

        ws.addEventListener("message", (event) => {
            handleIncomingPayload(event.data);
        });

        ws.addEventListener("close", () => {
            state.authenticated = false;
            if (state.socket === ws) state.socket = null;
            if (state.manualClose) {
                setStatus("disconnected", "Disconnected");
            } else {
                scheduleReconnect();
            }
        });

        ws.addEventListener("error", () => {});
    }

    function sendChatMessage(text) {
        const trimmed = text.trim();
        if (!trimmed) return;

        const isGroup = state.mode === "group";
        const target = isGroup ? "ALL" : state.activeTarget.trim().toLowerCase();
        const threadKey = getThreadKey(state.mode, target);
        const msgId = generateMsgId();

        // Exact packet expected by server.py: {"type": "message", "message_id": ..., "recipient_id": ..., "body": ...}
        const outbound = {
            type: "message",
            message_id: msgId,
            recipient_id: target,
            body: trimmed,
        };

        if (state.socket && state.socket.readyState === WebSocket.OPEN && state.authenticated) {
            state.socket.send(JSON.stringify(outbound));
            appendMessage({
                msg_id: msgId,
                threadKey,
                sender: state.username,
                recipient: target,
                text: trimmed,
                direction: "outgoing",
                protocol: state.protocol,
                encrypted: state.encrypt,
                status: "sending",
                timestamp: new Date().toISOString(),
            });
        } else {
            appendMessage({
                direction: "system",
                text: "Not logged in yet—open Settings, enter username & password, and click Apply & Connect.",
            });
        }
    }

    els.messageForm.addEventListener("submit", (e) => {
        e.preventDefault();
        const val = els.messageInput.value;
        if (!val.trim()) return;
        sendChatMessage(val);
        els.messageInput.value = "";
        els.messageInput.focus();
    });

    els.reconnectBtn.addEventListener("click", () => {
        state.manualClose = false;
        state.reconnectAttempts = 0;
        connectSocket();
    });

    els.toggleSettingsBtn.addEventListener("click", () => {
        const isHidden = els.settingsPanel.classList.toggle("hidden");
        els.toggleSettingsBtn.setAttribute("aria-expanded", String(!isHidden));
    });

    els.applySessionBtn.addEventListener("click", () => {
        state.username = (els.usernameInput.value || "alice").trim().toLowerCase();
        state.password = els.passwordInput.value || "1234";
        state.authMode = els.authModeSelect.value;
        state.mode = els.chatModeSelect.value;
        state.activeTarget = state.mode === "group" ? "ALL" : (els.targetInput.value || "bob").trim().toLowerCase();
        state.protocol = els.protocolSelect.value;
        state.wsUrl = (els.wsUrlInput.value || defaultWsUrl).trim();
        state.encrypt = els.encryptToggle.checked;

        // Clear seen IDs on re-login so history loads cleanly
        state.seenMessageIds.clear();
        for (const k of Object.keys(state.threads)) {
            state.threads[k] = [];
        }

        const key = getThreadKey(state.mode, state.activeTarget);
        ensureThread(key);
        persistPrefs();
        syncInputsFromState();
        renderActiveThread();
        connectSocket();
    });

    els.clearThreadBtn.addEventListener("click", () => {
        const key = getThreadKey(state.mode, state.activeTarget);
        state.threads[key] = [];
        renderActiveThread();
    });

    els.simulateBtn.addEventListener("click", () => {
        const target = state.activeTarget || "bob";
        handleIncomingPayload({
            type: "message",
            message_id: generateMsgId(),
            sender_id: state.mode === "group" ? "teammate" : target,
            recipient_id: state.mode === "group" ? "ALL" : state.username,
            body: `Test message via ${state.protocol} over local Wi-Fi`,
            timestamp: Date.now() / 1000,
        });
    });

    window.addEventListener("online", () => {
        if (!state.manualClose && (!state.socket || state.socket.readyState !== WebSocket.OPEN)) {
            state.reconnectAttempts = 0;
            connectSocket();
        }
    });

    ensureThread(getThreadKey(state.mode, state.activeTarget));
    syncInputsFromState();
    renderActiveThread();
    connectSocket();
})();