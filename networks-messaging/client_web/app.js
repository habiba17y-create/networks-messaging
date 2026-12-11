(() => {
    const DEFAULT_PORT = 8765;
    const TYPING_STOP_DELAY_MS = 1500;
    const host = window.location.hostname || "localhost";
    const defaultWsUrl = `ws://${host}:${DEFAULT_PORT}`;

    const savedProtocol = localStorage.getItem("csen503_protocol") || "json";

    const state = {
        username: localStorage.getItem("csen503_user") || "alice",
        password: localStorage.getItem("csen503_pass") || "1234",
        authMode: localStorage.getItem("csen503_auth_mode") || "register",
        activeTarget: localStorage.getItem("csen503_target") || "bob",
        mode: localStorage.getItem("csen503_mode") || "direct",
        protocol: savedProtocol === "custom_framed" ? "custom_frame" : savedProtocol,
        wsUrl: localStorage.getItem("csen503_ws_url") || defaultWsUrl,
        encrypt: localStorage.getItem("csen503_encrypt") === "true",
        authenticated: false,
        isConnecting: false,
        socket: null,
        manualClose: false,
        reconnectTimer: null,
        reconnectAttempts: 0,
        isTypingSent: false,
        typingStopTimer: null,
        activeTypers: {}, // { [threadKey]: Set<string> }
        seenMessageIds: new Set(),
        readMessageIds: new Set(),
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
        newGroupBtn: document.getElementById("newGroupBtn"),
        activeUserLabel: document.getElementById("activeUserLabel"),
        conversationList: document.getElementById("conversationList"),
        activeThreadTitle: document.getElementById("activeThreadTitle"),
        threadMeta: document.getElementById("threadMeta"),
        clearThreadBtn: document.getElementById("clearThreadBtn"),
        messagesList: document.getElementById("messagesList"),
        typingIndicator: document.getElementById("typingIndicator"),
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
        if (mode === "group" || clean === "all" || clean.startsWith("#")) {
            return `room:${clean.replace(/^#/, "")}`;
        }
        return `dm:${clean}`;
    }

    function ensureThread(threadKey) {
        if (!state.threads[threadKey]) {
            state.threads[threadKey] = [];
        }
        if (typeof state.unreadCounts[threadKey] !== "number") {
            state.unreadCounts[threadKey] = 0;
        }
        if (!state.activeTypers[threadKey]) {
            state.activeTypers[threadKey] = new Set();
        }
    }

    function renderTypingIndicator() {
        if (!els.typingIndicator) return;
        const threadKey = getThreadKey(state.mode, state.activeTarget);
        ensureThread(threadKey);
        const typers = Array.from(state.activeTypers[threadKey]);

        if (typers.length === 0) {
            els.typingIndicator.textContent = "";
        } else if (typers.length === 1) {
            els.typingIndicator.textContent = `@${typers[0]} is typing...`;
        } else {
            els.typingIndicator.textContent = `${typers.map((u) => `@${u}`).join(", ")} are typing...`;
        }
    }

    function setRemoteTyping(threadKey, sender, isTyping) {
        if (!sender || sender.toLowerCase() === state.username.toLowerCase()) return;
        ensureThread(threadKey);
        const cleanSender = sender.toLowerCase();
        if (isTyping) {
            state.activeTypers[threadKey].add(cleanSender);
        } else {
            state.activeTypers[threadKey].delete(cleanSender);
        }
        renderTypingIndicator();
    }

    function sendTypingState(isTyping) {
        if (!state.socket || state.socket.readyState !== WebSocket.OPEN || !state.authenticated) {
            state.isTypingSent = false;
            return;
        }
        if (state.isTypingSent === isTyping) {
            return;
        }
        state.isTypingSent = isTyping;

        const isBroadcast = state.mode === "group" && state.activeTarget.toUpperCase() === "ALL";
        const recipient = isBroadcast ? "ALL" : state.activeTarget.trim().toLowerCase();
        if (!recipient) return;

        state.socket.send(JSON.stringify({
            type: "typing",
            protocol: state.protocol,
            message_id: generateMsgId(),
            recipient_id: recipient,
            is_typing: isTyping,
            payload: isTyping ? "start" : "stop",
            timestamp: Date.now() / 1000,
        }));
    }

    function scheduleTypingStop() {
        if (state.typingStopTimer) {
            clearTimeout(state.typingStopTimer);
        }
        state.typingStopTimer = setTimeout(() => {
            state.typingStopTimer = null;
            sendTypingState(false);
        }, TYPING_STOP_DELAY_MS);
    }

    function stopTypingNow() {
        if (state.typingStopTimer) {
            clearTimeout(state.typingStopTimer);
            state.typingStopTimer = null;
        }
        sendTypingState(false);
    }

    function syncProtocolWithServer() {
        if (state.socket && state.socket.readyState === WebSocket.OPEN) {
            state.socket.send(JSON.stringify({
                type: "set_protocol",
                protocol: state.protocol,
            }));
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

    function loadReadIds() {
        try {
            const raw = localStorage.getItem(`csen503_read_${state.username}`);
            state.readMessageIds = new Set(raw ? JSON.parse(raw) : []);
        } catch {
            state.readMessageIds = new Set();
        }
    }

    function saveReadIds() {
        const recent = Array.from(state.readMessageIds).slice(-500);
        localStorage.setItem(`csen503_read_${state.username}`, JSON.stringify(recent));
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
            if (!state.readMessageIds.has(normalized.msg_id)) {
                state.unreadCounts[threadKey] = (state.unreadCounts[threadKey] || 0) + 1;
            }
            renderConversations();
            return;
        }

        if (threadKey === currentThreadKey) {
            if (normalized.direction === "incoming" && !state.readMessageIds.has(normalized.msg_id)) {
                state.readMessageIds.add(normalized.msg_id);
                saveReadIds();
            }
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
        let addedRead = false;
        for (const msg of state.threads[threadKey]) {
            if (msg.direction === "incoming" && !state.readMessageIds.has(msg.msg_id)) {
                state.readMessageIds.add(msg.msg_id);
                addedRead = true;
            }
            renderMessageNode(msg);
        }
        if (addedRead) saveReadIds();

        updateThreadHeader();
        renderConversations();
        renderTypingIndicator();
        els.messagesList.scrollTop = els.messagesList.scrollHeight;
    }

    function updateThreadHeader() {
        const threadKey = getThreadKey(state.mode, state.activeTarget);
        const count = (state.threads[threadKey] || []).length;
        if (threadKey === "room:all") {
            els.activeThreadTitle.textContent = "Broadcast #ALL";
        } else if (threadKey.startsWith("room:")) {
            els.activeThreadTitle.textContent = `Group #${threadKey.slice(5)}`;
        } else {
            els.activeThreadTitle.textContent = `Chat with @${state.activeTarget}`;
        }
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
            if (key === "room:all") {
                label.textContent = "#ALL (Broadcast)";
            } else if (key.startsWith("room:")) {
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
                stopTypingNow();
                if (key === "room:all") {
                    state.mode = "group";
                    state.activeTarget = "ALL";
                } else if (key.startsWith("room:")) {
                    state.mode = "group";
                    state.activeTarget = `#${key.slice(5)}`;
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

        if (packet.type === "auth_ok") {
            state.authenticated = true;
            state.username = packet.user_id || state.username;
            state.authMode = "login";
            loadReadIds();
            persistPrefs();
            syncInputsFromState();
            syncProtocolWithServer();
            setStatus("connected", `Logged in (@${state.username})`);
            appendMessage({
                direction: "system",
                text: `Authenticated as @${state.username}.`,
            });
            return;
        }

        if (packet.type === "auth_error") {
            if (
                packet.reason === "username already taken" &&
                state.authMode === "register" &&
                state.socket &&
                state.socket.readyState === WebSocket.OPEN
            ) {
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

        if (packet.type === "users" && Array.isArray(packet.users)) {
            for (const u of packet.users) {
                if (u && u.toLowerCase() !== state.username.toLowerCase()) {
                    ensureThread(`dm:${u.toLowerCase()}`);
                }
            }
            renderConversations();
            return;
        }

        if (packet.type === "group_created" && packet.group_id) {
            const cleanGroup = packet.group_id.toLowerCase();
            const key = getThreadKey("group", cleanGroup);
            ensureThread(key);
            renderConversations();
            appendMessage({
                threadKey: key,
                direction: "system",
                text: `Group ${cleanGroup} members: ${(packet.members || []).join(", ")}`,
            });
            return;
        }

        if (packet.type === "history" && Array.isArray(packet.messages)) {
            for (const item of packet.messages) {
                handleIncomingPayload({ ...item, type: "message" });
            }
            return;
        }

        if (packet.type === "accepted" && packet.message_id) {
            markMessageStatus(packet.message_id, "saved");
            return;
        }

        if (packet.type === "typing") {
            const sender = packet.sender_id || packet.sender || "";
            const recipient = packet.recipient_id || packet.recipient || "";
            const isBroadcast = recipient.toUpperCase() === "ALL";
            const isNamedGroup = recipient.startsWith("#");
            const threadKey = getThreadKey(isBroadcast || isNamedGroup ? "group" : "direct", isBroadcast ? "all" : isNamedGroup ? recipient : sender);
            const activeTyping =
                typeof packet.is_typing === "boolean"
                    ? packet.is_typing
                    : String(packet.payload || "").toLowerCase() === "start";
            setRemoteTyping(threadKey, sender, activeTyping);
            return;
        }

        if (packet.type === "error") {
            appendMessage({
                direction: "system",
                text: `Server error: ${packet.reason || JSON.stringify(packet)}`,
            });
            return;
        }

        if (packet.type === "message") {
            const sender = packet.sender_id || packet.sender || "peer";
            const recipient = packet.recipient_id || packet.recipient || "";
            const isSelf = sender.toLowerCase() === state.username.toLowerCase();
            const isBroadcast = recipient.toUpperCase() === "ALL";
            const isNamedGroup = recipient.startsWith("#");
            const peer = isBroadcast ? "all" : isNamedGroup ? recipient : isSelf ? recipient : sender;
            const threadKey = getThreadKey(isBroadcast || isNamedGroup ? "group" : "direct", peer);
            const msgId = packet.message_id || packet.msg_id || generateMsgId();

            // Clear typing indicator once a real message arrives from this sender
            setRemoteTyping(threadKey, sender, false);

            if (!isSelf && state.socket && state.socket.readyState === WebSocket.OPEN) {
                state.socket.send(JSON.stringify({ type: "ack", message_id: msgId }));
            }

            if (isSelf && isNamedGroup) {
                return;
            }

            appendMessage({
                msg_id: msgId,
                threadKey,
                sender,
                recipient,
                text: packet.body ?? packet.payload ?? "",
                direction: isSelf ? "outgoing" : "incoming",
                protocol: packet.protocol || state.protocol,
                timestamp: packet.timestamp,
            });
        }
    }

    function scheduleReconnect() {
        if (state.manualClose || state.isConnecting) return;
        if (state.reconnectTimer) clearTimeout(state.reconnectTimer);

        state.reconnectAttempts += 1;
        const delayMs = Math.min(1000 * Math.pow(1.5, state.reconnectAttempts - 1), 8000);
        setStatus("reconnecting", `Reconnecting (${Math.round(delayMs / 1000)}s)...`);

        state.reconnectTimer = setTimeout(() => {
            state.reconnectTimer = null;
            connectSocket();
        }, delayMs);
    }

    function connectSocket(force = false) {
        if (state.isConnecting && !force) return;

        if (state.reconnectTimer) {
            clearTimeout(state.reconnectTimer);
            state.reconnectTimer = null;
        }

        if (state.socket) {
            const oldWs = state.socket;
            state.socket = null;
            state.manualClose = true;
            try {
                oldWs.close();
            } catch { }
        }

        state.isConnecting = true;
        state.manualClose = false;
        state.authenticated = false;
        state.isTypingSent = false;
        setStatus("reconnecting", "Connecting...");

        let ws;
        try {
            ws = new WebSocket(state.wsUrl);
        } catch {
            state.isConnecting = false;
            setStatus("disconnected", "Invalid URL");
            scheduleReconnect();
            return;
        }

        state.socket = ws;

        ws.addEventListener("open", () => {
            if (state.socket !== ws) return;
            state.isConnecting = false;
            state.reconnectAttempts = 0;
            setStatus("reconnecting", "Authenticating...");

            ws.send(JSON.stringify({
                type: state.authMode,
                user_id: state.username,
                password: state.password,
            }));
        });

        ws.addEventListener("message", (event) => {
            if (state.socket !== ws) return;
            handleIncomingPayload(event.data);
        });

        ws.addEventListener("close", () => {
            if (state.socket !== ws) return;
            state.isConnecting = false;
            state.authenticated = false;
            state.isTypingSent = false;
            state.socket = null;
            if (state.manualClose) {
                setStatus("disconnected", "Disconnected");
            } else {
                scheduleReconnect();
            }
        });

        ws.addEventListener("error", () => { });
    }

    function sendChatMessage(text) {
        const trimmed = text.trim();
        if (!trimmed) return;

        stopTypingNow();

        const isBroadcast = state.mode === "group" && state.activeTarget.toUpperCase() === "ALL";
        const target = isBroadcast ? "ALL" : state.activeTarget.trim().toLowerCase();
        const threadKey = getThreadKey(state.mode, target);
        const msgId = generateMsgId();

        const outbound = {
            type: "message",
            protocol: state.protocol,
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

    els.messageInput.addEventListener("input", () => {
        if (!els.messageInput.value.trim()) {
            stopTypingNow();
            return;
        }
        sendTypingState(true);
        scheduleTypingStop();
    });

    els.messageInput.addEventListener("blur", () => {
        stopTypingNow();
    });

    if (els.newGroupBtn) {
        els.newGroupBtn.addEventListener("click", () => {
            if (!state.socket || state.socket.readyState !== WebSocket.OPEN || !state.authenticated) {
                alert("Connect and log in first before creating a group.");
                return;
            }
            const rawName = prompt("Enter new group name (e.g. team1):");
            if (!rawName || !rawName.trim()) return;

            const rawMembers = prompt("Enter member usernames separated by commas (e.g. bob, charlie):");
            const members = (rawMembers || "")
                .split(",")
                .map((m) => m.trim().toLowerCase())
                .filter(Boolean);

            const groupId = rawName.trim().toLowerCase().startsWith("#")
                ? rawName.trim().toLowerCase()
                : `#${rawName.trim().toLowerCase()}`;

            state.socket.send(JSON.stringify({
                type: "create_group",
                group_id: groupId,
                members,
            }));

            state.mode = "group";
            state.activeTarget = groupId;
            ensureThread(getThreadKey("group", groupId));
            persistPrefs();
            syncInputsFromState();
            renderActiveThread();
        });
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
        connectSocket(true);
    });

    els.toggleSettingsBtn.addEventListener("click", () => {
        const isHidden = els.settingsPanel.classList.toggle("hidden");
        els.toggleSettingsBtn.setAttribute("aria-expanded", String(!isHidden));
    });

    els.protocolSelect.addEventListener("change", () => {
        const val = els.protocolSelect.value;
        state.protocol = val === "custom_framed" ? "custom_frame" : val;
        persistPrefs();
        updateThreadHeader();
        syncProtocolWithServer();
    });

    els.applySessionBtn.addEventListener("click", () => {
        stopTypingNow();
        state.username = (els.usernameInput.value || "alice").trim().toLowerCase();
        state.password = els.passwordInput.value || "1234";
        state.authMode = els.authModeSelect.value;
        state.mode = els.chatModeSelect.value;
        state.activeTarget =
            state.mode === "group" && els.targetInput.value.toUpperCase() === "ALL"
                ? "ALL"
                : (els.targetInput.value || "bob").trim().toLowerCase();
        const rawProto = els.protocolSelect.value;
        state.protocol = rawProto === "custom_framed" ? "custom_frame" : rawProto;
        state.wsUrl = (els.wsUrlInput.value || defaultWsUrl).trim();
        state.encrypt = els.encryptToggle.checked;

        loadReadIds();
        state.seenMessageIds.clear();
        for (const k of Object.keys(state.threads)) {
            state.threads[k] = [];
            state.unreadCounts[k] = 0;
        }

        const key = getThreadKey(state.mode, state.activeTarget);
        ensureThread(key);
        persistPrefs();
        syncInputsFromState();
        renderActiveThread();
        connectSocket(true);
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
            recipient_id: state.mode === "group" ? target : state.username,
            body: `Test message via ${state.protocol} over local Wi-Fi`,
            timestamp: Date.now() / 1000,
        });
    });

    window.addEventListener("beforeunload", () => {
        stopTypingNow();
    });

    window.addEventListener("online", () => {
        if (!state.manualClose && !state.isConnecting && (!state.socket || state.socket.readyState === WebSocket.CLOSED)) {
            state.reconnectAttempts = 0;
            connectSocket();
        }
    });

    loadReadIds();
    ensureThread(getThreadKey(state.mode, state.activeTarget));
    syncInputsFromState();
    renderActiveThread();
    connectSocket();
})();