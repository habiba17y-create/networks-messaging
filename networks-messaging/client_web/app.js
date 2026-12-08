(() => {
    const DEFAULT_PORT = 8765;
    const host = window.location.hostname || "localhost";
    const defaultWsUrl = `ws://${host}:${DEFAULT_PORT}`;

    const state = {
        username: localStorage.getItem("csen503_user") || "alice",
        activeTarget: localStorage.getItem("csen503_target") || "bob",
        mode: localStorage.getItem("csen503_mode") || "direct", // "direct" | "group"
        protocol: localStorage.getItem("csen503_protocol") || "json", // "json" | "custom_framed"
        wsUrl: localStorage.getItem("csen503_ws_url") || defaultWsUrl,
        encrypt: localStorage.getItem("csen503_encrypt") === "true",
        socket: null,
        manualClose: false,
        reconnectTimer: null,
        reconnectAttempts: 0,
        seenMessageIds: new Set(),
        // Distinct chat logs keyed by conversation id (e.g., "dm:bob" or "room:general")
        threads: {
            "dm:bob": [],
            "room:general": [],
        },
        unreadCounts: {},
    };

    const els = {
        connectionBadge: document.getElementById("connectionBadge"),
        reconnectBtn: document.getElementById("reconnectBtn"),
        toggleSettingsBtn: document.getElementById("toggleSettingsBtn"),
        settingsPanel: document.getElementById("settingsPanel"),
        usernameInput: document.getElementById("usernameInput"),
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
        const clean = (peerOrRoom || "general").trim().toLowerCase();
        return mode === "group" ? `room:${clean}` : `dm:${clean}`;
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
        const date = isoOrEpoch ? new Date(isoOrEpoch) : new Date();
        if (Number.isNaN(date.getTime())) return "";
        return date.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", second: "2-digit" });
    }

    function setStatus(kind, label) {
        els.connectionBadge.className = `status-badge status-${kind}`;
        els.connectionBadge.textContent = label;
    }

    function persistPrefs() {
        localStorage.setItem("csen503_user", state.username);
        localStorage.setItem("csen503_target", state.activeTarget);
        localStorage.setItem("csen503_mode", state.mode);
        localStorage.setItem("csen503_protocol", state.protocol);
        localStorage.setItem("csen503_ws_url", state.wsUrl);
        localStorage.setItem("csen503_encrypt", String(state.encrypt));
    }

    function syncInputsFromState() {
        els.usernameInput.value = state.username;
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

        // Prevent duplicate messages across retries, reconnections, or sync flushes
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
            direction: entry.direction || "incoming", // "outgoing" | "incoming" | "system"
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
            state.mode === "group" ? `Room #${state.activeTarget}` : `Chat with @${state.activeTarget}`;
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
                label.textContent = `#${key.slice(5)}`;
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
                    state.activeTarget = key.slice(5);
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

    function markMessageAcked(msgId) {
        if (!msgId) return;
        for (const list of Object.values(state.threads)) {
            for (const m of list) {
                if (m.msg_id === msgId) {
                    m.status = "delivered";
                }
            }
        }
        const row = els.messagesList.querySelector(`[data-msg-id="${CSS.escape(msgId)}"] .msg-meta`);
        if (row) {
            row.textContent = row.textContent.replace(/\bsent\b/, "delivered");
        }
    }

    function handleIncomingPayload(rawData) {
        let packet;
        try {
            packet = typeof rawData === "string" ? JSON.parse(rawData) : rawData;
        } catch {
            appendMessage({
                direction: "system",
                text: String(rawData),
            });
            return;
        }

        if (!packet || typeof packet !== "object") return;

        if (packet.type === "ack" && packet.msg_id) {
            markMessageAcked(packet.msg_id);
            return;
        }

        if (packet.type === "sync" && Array.isArray(packet.messages)) {
            for (const item of packet.messages) {
                handleIncomingPayload({ ...item, type: item.type || "message" });
            }
            return;
        }

        if (packet.type === "system" || packet.type === "error") {
            appendMessage({
                msg_id: packet.msg_id,
                direction: "system",
                text: packet.payload || packet.message || JSON.stringify(packet),
                timestamp: packet.timestamp,
            });
            return;
        }

        // Standard chat message (direct or room)
        const sender = packet.sender || "peer";
        const isSelf = sender.toLowerCase() === state.username.toLowerCase();
        const isRoom = Boolean(packet.room);
        const peerOrRoom = isRoom ? packet.room : isSelf ? packet.recipient || state.activeTarget : sender;
        const threadKey = getThreadKey(isRoom ? "group" : "direct", peerOrRoom);

        appendMessage({
            msg_id: packet.msg_id,
            threadKey,
            sender,
            recipient: packet.recipient || "",
            text: packet.payload ?? packet.text ?? "",
            direction: isSelf ? "outgoing" : "incoming",
            protocol: packet.protocol || state.protocol,
            encrypted: Boolean(packet.encrypted),
            timestamp: packet.timestamp,
        });
    }

    function scheduleReconnect() {
        if (state.manualClose) return;
        if (state.reconnectTimer) {
            clearTimeout(state.reconnectTimer);
        }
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
        setStatus("reconnecting", "Connecting...");

        let ws;
        try {
            ws = new WebSocket(state.wsUrl);
        } catch (err) {
            setStatus("disconnected", "Invalid URL");
            scheduleReconnect();
            return;
        }

        state.socket = ws;

        ws.addEventListener("open", () => {
            state.reconnectAttempts = 0;
            setStatus("connected", "Connected");

            // Register session and request any missed/offline messages
            const helloPacket = {
                type: "auth",
                msg_id: generateMsgId(),
                sender: state.username,
                protocol: state.protocol,
                room: state.mode === "group" ? state.activeTarget : null,
                timestamp: new Date().toISOString(),
            };
            ws.send(JSON.stringify(helloPacket));

            appendMessage({
                direction: "system",
                text: `Connected as @${state.username} using ${state.protocol}.`,
            });
        });

        ws.addEventListener("message", (event) => {
            handleIncomingPayload(event.data);
        });

        ws.addEventListener("close", () => {
            if (state.socket === ws) {
                state.socket = null;
            }
            if (state.manualClose) {
                setStatus("disconnected", "Disconnected");
            } else {
                scheduleReconnect();
            }
        });

        ws.addEventListener("error", () => {
            // 'close' event follows and handles status/reconnect cleanly
        });
    }

    function sendChatMessage(text) {
        const trimmed = text.trim();
        if (!trimmed) return;

        const target = state.activeTarget.trim() || "general";
        const isGroup = state.mode === "group";
        const threadKey = getThreadKey(state.mode, target);
        const msgId = generateMsgId();

        const outbound = {
            type: "message",
            msg_id: msgId,
            sender: state.username,
            recipient: isGroup ? null : target,
            room: isGroup ? target : null,
            protocol: state.protocol,
            encrypted: state.encrypt,
            payload: trimmed,
            timestamp: new Date().toISOString(),
        };

        if (state.socket && state.socket.readyState === WebSocket.OPEN) {
            state.socket.send(JSON.stringify(outbound));
            appendMessage({
                msg_id: msgId,
                threadKey,
                sender: state.username,
                recipient: outbound.recipient || "",
                text: trimmed,
                direction: "outgoing",
                protocol: state.protocol,
                encrypted: state.encrypt,
                status: "sent",
                timestamp: outbound.timestamp,
            });
        } else {
            // Queue locally if socket isn't open yet, and flush once open
            appendMessage({
                msg_id: msgId,
                threadKey,
                sender: state.username,
                recipient: outbound.recipient || "",
                text: trimmed,
                direction: "outgoing",
                protocol: state.protocol,
                encrypted: state.encrypt,
                status: "queued",
                timestamp: outbound.timestamp,
            });
            scheduleReconnect();
        }
    }

    // Event listeners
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
        state.username = (els.usernameInput.value || "guest").trim().toLowerCase();
        state.activeTarget = (els.targetInput.value || "general").trim().toLowerCase();
        state.mode = els.chatModeSelect.value;
        state.protocol = els.protocolSelect.value;
        state.wsUrl = (els.wsUrlInput.value || defaultWsUrl).trim();
        state.encrypt = els.encryptToggle.checked;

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

    // Lets you verify UI bubbles, timestamps, and duplicate filtering before backend is ready
    els.simulateBtn.addEventListener("click", () => {
        const target = state.activeTarget || "bob";
        handleIncomingPayload({
            type: "message",
            msg_id: generateMsgId(),
            sender: state.mode === "group" ? "teammate" : target,
            recipient: state.username,
            room: state.mode === "group" ? target : null,
            protocol: state.protocol,
            encrypted: state.encrypt,
            payload: `Test message via ${state.protocol} over local Wi-Fi`,
            timestamp: new Date().toISOString(),
        });
    });

    window.addEventListener("online", () => {
        if (!state.manualClose && (!state.socket || state.socket.readyState !== WebSocket.OPEN)) {
            state.reconnectAttempts = 0;
            connectSocket();
        }
    });

    // Initial render
    ensureThread(getThreadKey(state.mode, state.activeTarget));
    syncInputsFromState();
    renderActiveThread();
    connectSocket();
})();