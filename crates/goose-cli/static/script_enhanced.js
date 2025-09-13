// Enhanced Goose Web UI JavaScript
class GooseChat {
    constructor() {
        this.socket = null;
        this.currentSessionId = null;
        this.sessions = new Map();
        this.isConnected = false;
        this.settings = this.loadSettings();
        this.logs = [];
        
        this.initializeElements();
        this.initializeEventListeners();
        this.connectWebSocket();
        this.loadSessions();
        this.applyTheme();
    }

    initializeElements() {
        // Sidebar elements
        this.sessionList = document.getElementById('session-list');
        this.newSessionBtn = document.getElementById('new-session-btn');
        this.settingsBtn = document.getElementById('settings-btn');
        this.connectionIndicator = document.getElementById('connection-indicator');
        
        // Chat elements
        this.messagesContainer = document.getElementById('messages');
        this.messageInput = document.getElementById('message-input');
        this.sendButton = document.getElementById('send-button');
        this.sessionTitle = document.getElementById('session-title');
        
        // Header controls
        this.exportBtn = document.getElementById('export-btn');
        this.clearBtn = document.getElementById('clear-btn');
        this.infoBtn = document.getElementById('info-btn');
        
        // Modals
        this.settingsModal = document.getElementById('settings-modal');
        this.infoModal = document.getElementById('info-modal');
        
        // Settings
        this.assetsPath = document.getElementById('assets-path');
        this.themeSelect = document.getElementById('theme-select');
        this.logLevel = document.getElementById('log-level');
        this.enableNotifications = document.getElementById('enable-notifications');
        
        // Logs
        this.logsPanel = document.getElementById('logs-panel');
        this.logsContent = document.getElementById('logs-content');
        this.logFilter = document.getElementById('log-filter');
        this.toggleLogs = document.getElementById('toggle-logs');
        this.clearLogs = document.getElementById('clear-logs');
    }

    initializeEventListeners() {
        // Session management
        this.newSessionBtn.addEventListener('click', () => this.createNewSession());
        
        // Message sending
        this.sendButton.addEventListener('click', () => this.sendMessage());
        this.messageInput.addEventListener('keydown', (e) => {
            if (e.key === 'Enter' && !e.shiftKey) {
                e.preventDefault();
                this.sendMessage();
            }
        });
        
        // Settings
        this.settingsBtn.addEventListener('click', () => this.showSettings());
        document.getElementById('save-settings').addEventListener('click', () => this.saveSettings());
        document.getElementById('cancel-settings').addEventListener('click', () => this.hideSettings());
        document.getElementById('close-settings').addEventListener('click', () => this.hideSettings());
        
        // Info modal
        this.infoBtn.addEventListener('click', () => this.showSessionInfo());
        document.getElementById('close-info').addEventListener('click', () => this.hideInfo());
        
        // Header controls
        this.exportBtn.addEventListener('click', () => this.exportSession());
        this.clearBtn.addEventListener('click', () => this.clearMessages());
        
        // Logs
        this.toggleLogs.addEventListener('click', () => this.toggleLogsPanel());
        this.clearLogs.addEventListener('click', () => this.clearLogsContent());
        this.logFilter.addEventListener('change', () => this.filterLogs());
        
        // Theme
        this.themeSelect.addEventListener('change', () => this.applyTheme());
        
        // Toolbar
        document.getElementById('attach-btn').addEventListener('click', () => this.attachFile());
        document.getElementById('code-btn').addEventListener('click', () => this.insertCodeBlock());
    }

    connectWebSocket() {
        const protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
        const wsUrl = `${protocol}//${window.location.host}/ws`;
        
        this.log('info', `Connecting to WebSocket: ${wsUrl}`);
        this.socket = new WebSocket(wsUrl);
        
        this.socket.onopen = () => {
            this.log('info', 'WebSocket connected');
            this.isConnected = true;
            this.updateConnectionStatus(true);
            
            // Re-enable controls
            this.messageInput.disabled = false;
            this.sendButton.disabled = false;
        };
        
        this.socket.onmessage = (event) => {
            try {
                const data = JSON.parse(event.data);
                this.handleServerMessage(data);
            } catch (e) {
                this.log('error', `Failed to parse message: ${e}`);
            }
        };
        
        this.socket.onclose = () => {
            this.log('warn', 'WebSocket disconnected');
            this.isConnected = false;
            this.updateConnectionStatus(false);
            
            // Disable controls
            this.messageInput.disabled = true;
            this.sendButton.disabled = true;
            
            // Attempt to reconnect after 3 seconds
            setTimeout(() => this.connectWebSocket(), 3000);
        };
        
        this.socket.onerror = (error) => {
            this.log('error', `WebSocket error: ${error}`);
        };
    }

    handleServerMessage(data) {
        this.log('debug', `Received message type: ${data.type}`);
        
        switch (data.type) {
            case 'response':
                this.handleResponse(data);
                break;
            case 'tool_request':
                this.handleToolRequest(data);
                break;
            case 'tool_response':
                this.handleToolResponse(data);
                break;
            case 'thinking':
                this.showThinking(data.message);
                break;
            case 'context_exceeded':
                this.handleContextExceeded(data);
                break;
            case 'cancelled':
                this.handleCancelled(data);
                break;
            case 'complete':
                this.handleComplete(data);
                break;
            case 'error':
                this.handleError(data);
                break;
            case 'session_list':
                this.updateSessionList(data.sessions);
                break;
            case 'session_created':
                this.onSessionCreated(data.session_id);
                break;
        }
    }

    createNewSession() {
        const sessionId = this.generateSessionId();
        this.log('info', `Creating new session: ${sessionId}`);
        
        // Create session locally
        const session = {
            id: sessionId,
            name: sessionId,
            messages: [],
            createdAt: Date.now(),
            lastActive: Date.now()
        };
        
        this.sessions.set(sessionId, session);
        this.switchToSession(sessionId);
        this.updateSessionListUI();
        
        // Notify server
        fetch('/api/sessions', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ session_id: sessionId })
        });
    }

    switchToSession(sessionId) {
        this.log('info', `Switching to session: ${sessionId}`);
        
        this.currentSessionId = sessionId;
        const session = this.sessions.get(sessionId);
        
        if (session) {
            this.sessionTitle.textContent = session.name || sessionId;
            this.renderMessages(session.messages);
            this.updateSessionListUI();
        }
        
        // Enable input
        this.messageInput.disabled = false;
        this.sendButton.disabled = false;
    }

    async loadSessions() {
        try {
            const response = await fetch('/api/sessions');
            const data = await response.json();
            
            if (data.sessions) {
                data.sessions.forEach(session => {
                    this.sessions.set(session.name, {
                        id: session.name,
                        name: session.name,
                        messages: [],
                        messageCount: session.message_count,
                        description: session.description
                    });
                });
                this.updateSessionListUI();
            }
        } catch (e) {
            this.log('error', `Failed to load sessions: ${e}`);
        }
    }

    updateSessionListUI() {
        this.sessionList.innerHTML = '';
        
        const sortedSessions = Array.from(this.sessions.values())
            .sort((a, b) => (b.lastActive || 0) - (a.lastActive || 0));
        
        sortedSessions.forEach(session => {
            const item = document.createElement('div');
            item.className = 'session-item';
            if (session.id === this.currentSessionId) {
                item.classList.add('active');
            }
            
            item.innerHTML = `
                <div class="session-item-title">${session.name || session.id}</div>
                <div class="session-item-meta">
                    <span>${session.messageCount || session.messages?.length || 0} messages</span>
                    <span>${this.formatTime(session.lastActive || session.createdAt)}</span>
                </div>
            `;
            
            item.addEventListener('click', () => this.switchToSession(session.id));
            this.sessionList.appendChild(item);
        });
    }

    sendMessage() {
        const content = this.messageInput.value.trim();
        if (!content || !this.currentSessionId || !this.isConnected) return;
        
        this.log('info', `Sending message to session ${this.currentSessionId}`);
        
        // Add message to UI immediately
        this.addMessage(content, 'user');
        
        // Send to server
        const message = {
            type: 'message',
            content: content,
            session_id: this.currentSessionId,
            timestamp: Date.now()
        };
        
        this.socket.send(JSON.stringify(message));
        
        // Clear input
        this.messageInput.value = '';
        
        // Update session
        const session = this.sessions.get(this.currentSessionId);
        if (session) {
            session.messages.push({ content, role: 'user', timestamp: Date.now() });
            session.lastActive = Date.now();
        }
        
        // Show thinking indicator
        this.showThinking();
    }

    addMessage(content, role, timestamp) {
        const messageDiv = document.createElement('div');
        messageDiv.className = `message ${role}`;
        
        const avatar = document.createElement('div');
        avatar.className = 'message-avatar';
        avatar.textContent = role === 'user' ? 'U' : 'G';
        
        const contentDiv = document.createElement('div');
        contentDiv.className = 'message-content';
        contentDiv.innerHTML = this.formatMessageContent(content);
        
        const timestampDiv = document.createElement('div');
        timestampDiv.className = 'message-timestamp';
        timestampDiv.textContent = this.formatTime(timestamp || Date.now());
        contentDiv.appendChild(timestampDiv);
        
        messageDiv.appendChild(avatar);
        messageDiv.appendChild(contentDiv);
        
        // Remove welcome message if present
        const welcome = this.messagesContainer.querySelector('.welcome-message');
        if (welcome) welcome.remove();
        
        // Remove thinking indicator if present
        this.hideThinking();
        
        this.messagesContainer.appendChild(messageDiv);
        this.messagesContainer.scrollTop = this.messagesContainer.scrollHeight;
    }

    handleResponse(data) {
        this.addMessage(data.content, 'assistant', data.timestamp);
        
        // Update session
        const session = this.sessions.get(this.currentSessionId);
        if (session) {
            session.messages.push({ 
                content: data.content, 
                role: 'assistant', 
                timestamp: data.timestamp 
            });
        }
        
        // Show notification if enabled and window not focused
        if (this.settings.enableNotifications && !document.hasFocus()) {
            this.showNotification('New message from Goose', data.content);
        }
    }

    handleToolRequest(data) {
        const toolDiv = document.createElement('div');
        toolDiv.className = 'tool-request';
        toolDiv.innerHTML = `
            <div class="tool-name">🔧 Tool: ${data.tool_name}</div>
            <div>Executing tool with arguments...</div>
        `;
        this.messagesContainer.appendChild(toolDiv);
        this.messagesContainer.scrollTop = this.messagesContainer.scrollHeight;
    }

    handleToolResponse(data) {
        const toolDiv = document.createElement('div');
        toolDiv.className = 'tool-response';
        toolDiv.innerHTML = `
            <div class="tool-name">✓ Tool completed</div>
        `;
        this.messagesContainer.appendChild(toolDiv);
        this.messagesContainer.scrollTop = this.messagesContainer.scrollHeight;
    }

    showThinking(message) {
        this.hideThinking();
        
        const thinkingDiv = document.createElement('div');
        thinkingDiv.id = 'thinking-indicator';
        thinkingDiv.className = 'thinking-indicator';
        thinkingDiv.innerHTML = `
            <div class="thinking-dots">
                <span></span>
                <span></span>
                <span></span>
            </div>
            <span>${message || 'Goose is thinking...'}</span>
        `;
        this.messagesContainer.appendChild(thinkingDiv);
        this.messagesContainer.scrollTop = this.messagesContainer.scrollHeight;
    }

    hideThinking() {
        const thinking = document.getElementById('thinking-indicator');
        if (thinking) thinking.remove();
    }

    handleComplete(data) {
        this.hideThinking();
        this.log('info', 'Response complete');
    }

    handleError(data) {
        this.hideThinking();
        this.log('error', `Error: ${data.message}`);
        this.addMessage(`Error: ${data.message}`, 'assistant');
    }

    handleCancelled(data) {
        this.hideThinking();
        this.log('info', 'Operation cancelled');
        this.addMessage('Operation cancelled', 'assistant');
    }

    handleContextExceeded(data) {
        this.log('warn', 'Context length exceeded');
        this.addMessage(`Context exceeded: ${data.message}`, 'assistant');
    }

    renderMessages(messages) {
        this.messagesContainer.innerHTML = '';
        
        if (messages.length === 0) {
            this.messagesContainer.innerHTML = `
                <div class="welcome-message">
                    <h2>Session: ${this.currentSessionId}</h2>
                    <p>Start a conversation...</p>
                </div>
            `;
        } else {
            messages.forEach(msg => {
                this.addMessage(msg.content, msg.role, msg.timestamp);
            });
        }
    }

    formatMessageContent(content) {
        // Escape HTML
        let formatted = content
            .replace(/&/g, '&amp;')
            .replace(/</g, '&lt;')
            .replace(/>/g, '&gt;');
        
        // Handle code blocks
        formatted = formatted.replace(/```(\w+)?\n([\s\S]*?)```/g, (match, lang, code) => {
            return `<pre><code class="language-${lang || 'plaintext'}">${code.trim()}</code></pre>`;
        });
        
        // Handle inline code
        formatted = formatted.replace(/`([^`]+)`/g, '<code>$1</code>');
        
        // Handle line breaks
        formatted = formatted.replace(/\n/g, '<br>');
        
        return formatted;
    }

    formatTime(timestamp) {
        if (!timestamp) return '';
        
        const date = new Date(timestamp);
        const now = new Date();
        const diff = now - date;
        
        if (diff < 60000) return 'just now';
        if (diff < 3600000) return `${Math.floor(diff / 60000)}m ago`;
        if (diff < 86400000) return `${Math.floor(diff / 3600000)}h ago`;
        
        return date.toLocaleDateString();
    }

    generateSessionId() {
        const now = new Date();
        const year = now.getFullYear();
        const month = String(now.getMonth() + 1).padStart(2, '0');
        const day = String(now.getDate()).padStart(2, '0');
        const hour = String(now.getHours()).padStart(2, '0');
        const minute = String(now.getMinutes()).padStart(2, '0');
        const second = String(now.getSeconds()).padStart(2, '0');
        const ms = String(now.getMilliseconds()).padStart(3, '0');
        
        return `${year}${month}${day}_${hour}${minute}${second}_${ms}`;
    }

    updateConnectionStatus(connected) {
        const statusDot = this.connectionIndicator.querySelector('.status-dot');
        const statusText = this.connectionIndicator.querySelector('.status-text');
        
        if (connected) {
            statusDot.classList.add('connected');
            statusText.textContent = 'Connected';
        } else {
            statusDot.classList.remove('connected');
            statusText.textContent = 'Disconnected';
        }
    }

    // Settings management
    loadSettings() {
        const saved = localStorage.getItem('goose-settings');
        return saved ? JSON.parse(saved) : {
            theme: 'auto',
            assetsPath: '',
            logLevel: 'info',
            enableNotifications: false
        };
    }

    saveSettings() {
        this.settings = {
            theme: this.themeSelect.value,
            assetsPath: this.assetsPath.value,
            logLevel: this.logLevel.value,
            enableNotifications: this.enableNotifications.checked
        };
        
        localStorage.setItem('goose-settings', JSON.stringify(this.settings));
        
        // Apply settings
        this.applyTheme();
        
        // Update server config if assets path changed
        if (this.settings.assetsPath) {
            fetch('/api/config', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ assets_path: this.settings.assetsPath })
            });
        }
        
        this.hideSettings();
        this.log('info', 'Settings saved');
    }

    showSettings() {
        this.assetsPath.value = this.settings.assetsPath || '';
        this.themeSelect.value = this.settings.theme || 'auto';
        this.logLevel.value = this.settings.logLevel || 'info';
        this.enableNotifications.checked = this.settings.enableNotifications || false;
        
        this.settingsModal.classList.remove('hidden');
    }

    hideSettings() {
        this.settingsModal.classList.add('hidden');
    }

    applyTheme() {
        const theme = this.settings.theme || 'auto';
        
        if (theme === 'auto') {
            const prefersDark = window.matchMedia('(prefers-color-scheme: dark)').matches;
            document.body.setAttribute('data-theme', prefersDark ? 'dark' : 'light');
        } else {
            document.body.setAttribute('data-theme', theme);
        }
    }

    // Session info
    async showSessionInfo() {
        if (!this.currentSessionId) return;
        
        const session = this.sessions.get(this.currentSessionId);
        const infoContent = document.getElementById('session-info-content');
        
        infoContent.innerHTML = `
            <div class="setting-group">
                <label>Session ID:</label>
                <div>${this.currentSessionId}</div>
            </div>
            <div class="setting-group">
                <label>Messages:</label>
                <div>${session?.messages?.length || 0}</div>
            </div>
            <div class="setting-group">
                <label>Created:</label>
                <div>${session?.createdAt ? new Date(session.createdAt).toLocaleString() : 'Unknown'}</div>
            </div>
            <div class="setting-group">
                <label>Last Active:</label>
                <div>${session?.lastActive ? new Date(session.lastActive).toLocaleString() : 'Unknown'}</div>
            </div>
        `;
        
        this.infoModal.classList.remove('hidden');
    }

    hideInfo() {
        this.infoModal.classList.add('hidden');
    }

    // Export/Import
    exportSession() {
        if (!this.currentSessionId) return;
        
        const session = this.sessions.get(this.currentSessionId);
        if (!session) return;
        
        const data = JSON.stringify(session, null, 2);
        const blob = new Blob([data], { type: 'application/json' });
        const url = URL.createObjectURL(blob);
        
        const a = document.createElement('a');
        a.href = url;
        a.download = `goose_session_${this.currentSessionId}.json`;
        a.click();
        
        URL.revokeObjectURL(url);
        this.log('info', 'Session exported');
    }

    clearMessages() {
        if (!this.currentSessionId) return;
        
        if (confirm('Clear all messages in this session?')) {
            const session = this.sessions.get(this.currentSessionId);
            if (session) {
                session.messages = [];
                this.renderMessages([]);
            }
        }
    }

    // File attachment
    attachFile() {
        const input = document.createElement('input');
        input.type = 'file';
        input.onchange = (e) => {
            const file = e.target.files[0];
            if (file) {
                // Handle file attachment
                this.log('info', `File selected: ${file.name}`);
                // TODO: Implement file upload
            }
        };
        input.click();
    }

    insertCodeBlock() {
        const currentValue = this.messageInput.value;
        const codeBlock = '\n```\n\n```\n';
        const cursorPos = this.messageInput.selectionStart;
        
        this.messageInput.value = 
            currentValue.slice(0, cursorPos) + 
            codeBlock + 
            currentValue.slice(cursorPos);
        
        // Position cursor inside code block
        this.messageInput.selectionStart = cursorPos + 4;
        this.messageInput.selectionEnd = cursorPos + 4;
        this.messageInput.focus();
    }

    // Logging
    log(level, message) {
        const entry = {
            timestamp: Date.now(),
            level,
            message
        };
        
        this.logs.push(entry);
        
        // Keep only last 1000 logs
        if (this.logs.length > 1000) {
            this.logs.shift();
        }
        
        // Add to UI if panel is visible
        if (!this.logsPanel.classList.contains('hidden')) {
            this.addLogEntry(entry);
        }
        
        // Console logging based on level
        const logLevel = this.settings.logLevel || 'info';
        const levels = ['error', 'warn', 'info', 'debug'];
        const currentLevelIndex = levels.indexOf(logLevel);
        const messageLevelIndex = levels.indexOf(level);
        
        if (messageLevelIndex <= currentLevelIndex) {
            console[level](message);
        }
    }

    addLogEntry(entry) {
        const logDiv = document.createElement('div');
        logDiv.className = `log-entry ${entry.level}`;
        logDiv.textContent = `[${new Date(entry.timestamp).toLocaleTimeString()}] ${entry.message}`;
        this.logsContent.appendChild(logDiv);
        
        // Auto-scroll
        this.logsContent.scrollTop = this.logsContent.scrollHeight;
    }

    toggleLogsPanel() {
        this.logsPanel.classList.toggle('hidden');
        
        if (!this.logsPanel.classList.contains('hidden')) {
            this.renderLogs();
        }
    }

    renderLogs() {
        this.logsContent.innerHTML = '';
        const filter = this.logFilter.value;
        
        this.logs
            .filter(log => filter === 'all' || log.level === filter)
            .forEach(log => this.addLogEntry(log));
    }

    filterLogs() {
        this.renderLogs();
    }

    clearLogsContent() {
        this.logs = [];
        this.logsContent.innerHTML = '';
    }

    // Notifications
    showNotification(title, body) {
        if (!('Notification' in window)) return;
        
        if (Notification.permission === 'granted') {
            new Notification(title, { body, icon: '/static/img/logo_dark.png' });
        } else if (Notification.permission !== 'denied') {
            Notification.requestPermission().then(permission => {
                if (permission === 'granted') {
                    new Notification(title, { body, icon: '/static/img/logo_dark.png' });
                }
            });
        }
    }
}

// Initialize the application
document.addEventListener('DOMContentLoaded', () => {
    window.gooseChat = new GooseChat();
});