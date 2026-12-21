import type { Server, ServerWebSocket } from 'bun';

// 服务监听端口
const PORT = numberFromEnv('PORT', 9998);
// 业务心跳广播间隔
const HEARTBEAT_MS = numberFromEnv('HEARTBEAT_INTERVAL', 30_000);
// 原生 WebSocket ping 发送间隔
const WS_PING_MS = numberFromEnv('WS_PING_INTERVAL', 10_000);
// 连续未响应 pong 的最大次数
const MAX_MISSED_WS_PONGS = numberFromEnv('MAX_MISSED_WS_PONGS', 3);
// 控制方无被控端接入时的最长空闲时间
const IDLE_TIMEOUT_MS = numberFromEnv('IDLE_TIMEOUT', 5 * 60_000);
// WebSocket 接入路径
const PREFIX = prefixFromEnv('PREFIX', '/');
// 控制方断开时用于关闭被控方的关闭码
const CLOSE_CONTROLLER_DISCONNECTED = 4000;
// 找不到目标控制方时使用的关闭码
const CLOSE_CONTROLLER_NOT_FOUND = 4001;
// 控制方空闲超时时使用的关闭码
const CLOSE_IDLE_TIMEOUT = 4002;
// 当前启用的最低日志等级
const ACTIVE_LOG_LEVEL = logLevelFromEnv();
// clientId 使用的随机字节数
const CLIENT_ID_BYTES = 4;
// Bound untrusted frames before JSON.parse to prevent stack exhaustion.
const maxMessageBytes = Number(Bun.env.MAX_MESSAGE_BYTES);
const MAX_MESSAGE_BYTES = Number.isSafeInteger(maxMessageBytes) &&
    maxMessageBytes > 0 && maxMessageBytes <= 1024 * 1024
    ? maxMessageBytes : 256 * 1024;
const INPUT_WINDOW_MS = 1000;
const MAX_MESSAGES_PER_WINDOW = 120;
const MAX_BYTES_PER_WINDOW = MAX_MESSAGE_BYTES * 8;
const OUTBOUND_BUFFER_BYTES = MAX_MESSAGE_BYTES * 8;
const MAX_JSON_DEPTH = 64;

interface WSData {
    tid?: string;
    inputBudget?: { start: number; messages: number; bytes: number };
    rejected?: boolean;
}

type JsonObject = Record<string, unknown>;
type LogLevel = 'debug' | 'info' | 'warn' | 'error';

interface MessageFrame {
    type: 'message';
    clientId?: string;
    data?: unknown;
}

class RelayServer {
    readonly port: number;
    // 控制方可管理多个被控方，反向映射用于处理被控方上报和断开
    private sockets = new Set<ServerWebSocket<WSData>>();
    private wsToClientId = new Map<ServerWebSocket<WSData>, string>();
    private controllersById = new Map<string, ServerWebSocket<WSData>>();
    private controlledClients = new Map<
        ServerWebSocket<WSData>,
        Map<string, ServerWebSocket<WSData>>
    >();
    private clientToController = new Map<
        ServerWebSocket<WSData>,
        ServerWebSocket<WSData>
    >();
    private idleTimers = new Map<ServerWebSocket<WSData>, Timer>();
    private missedWsPongs = new Map<ServerWebSocket<WSData>, number>();
    private heartbeatTimer?: Timer;
    private wsPingTimer?: Timer;
    private nextLogId = 0;
    private readonly logIds = new WeakMap<ServerWebSocket<WSData>, number>();

    private logId(ws: ServerWebSocket<WSData>): string {
        const id = this.logIds.get(ws);
        return id === undefined ? '-' : `#${id}`;
    }

    constructor(port = PORT) {
        this.port = port;
    }

    startHeartbeat(): void {
        if (this.heartbeatTimer) return;
        this.heartbeatTimer = setInterval(
            () => this.broadcastHeartbeat(),
            HEARTBEAT_MS,
        );
    }

    startWsPing(): void {
        if (this.wsPingTimer) return;
        this.wsPingTimer = setInterval(() => this.pingConnections(), WS_PING_MS);
    }

    sendFrame(ws: ServerWebSocket<WSData>, payload: JsonObject): void {
        ws.send(JSON.stringify(payload));
    }

    private broadcastHeartbeat(): void {
        const payload = JSON.stringify({ type: 'heartbeat' });
        for (const ws of this.sockets) {
            if (ws.readyState !== WebSocket.OPEN) continue;
            ws.send(payload);
        }
    }

    private pingConnections(): void {
        // 使用原生 ping/pong 清理长期无响应的连接
        for (const ws of this.sockets) {
            if (ws.readyState !== WebSocket.OPEN) continue;

            const missed = this.missedWsPongs.get(ws) ?? 0;
            if (missed >= MAX_MISSED_WS_PONGS) {
                log('warn', '连接探活超时', { 连接: this.logId(ws), 连续未响应: missed });
                ws.terminate();
                continue;
            }

            this.missedWsPongs.set(ws, missed + 1);
            ws.ping();
        }
    }

    onOpen(ws: ServerWebSocket<WSData>): void {
        this.logIds.set(ws, ++this.nextLogId);
        const clientId = this.createClientId();
        this.sendFrame(ws, { type: 'hello', clientId });

        this.sockets.add(ws);
        this.wsToClientId.set(ws, clientId);
        this.missedWsPongs.set(ws, 0);

        // 携带 tid 的连接是被控方，否则作为新的控制方
        if (ws.data.tid) {
            this.attachClient(ws, clientId, ws.data.tid);
        } else {
            this.attachController(ws, clientId);
        }
    }

    onMessage(
        ws: ServerWebSocket<WSData>,
        message: string | Buffer<ArrayBuffer>,
    ) {
        if (ws.data.rejected) return;
        const bytes = typeof message === 'string'
            ? Buffer.byteLength(message, 'utf8') : message.byteLength;
        if (bytes > MAX_MESSAGE_BYTES) {
            this.rejectInput(ws, 1009, 'payload_too_large');
            return;
        }

        // Charge every incoming message before parsing, regardless of role or type.
        const now = performance.now();
        let budget = ws.data.inputBudget;
        if (!budget || now - budget.start >= INPUT_WINDOW_MS) {
            budget = ws.data.inputBudget = { start: now, messages: 0, bytes: 0 };
        }
        if (++budget.messages > MAX_MESSAGES_PER_WINDOW ||
            (budget.bytes += bytes) > MAX_BYTES_PER_WINDOW) {
            this.rejectInput(ws, 1008, 'rate_limited');
            return;
        }

        const raw = message.toString();
        const scan = scanJsonEnvelope(raw, MAX_JSON_DEPTH);
        if (scan !== 'ok') {
            this.rejectInput(ws, scan === 'too_deep' ? 1009 : 1007,
                scan === 'too_deep' ? 'payload_too_large' : 'bad_request');
            return;
        }

        let parsed: unknown;
        try {
            parsed = JSON.parse(raw);
        } catch {
            this.rejectInput(ws, 1007, 'bad_request');
            return;
        }
        if (this.handlePingMessage(ws, parsed)) return;
        if (!isMessageFrame(parsed)) {
            return;
        }
        const msg = parsed;

        const clientId = this.wsToClientId.get(ws);
        if (!clientId) return;

        // 控制方消息按 clientId 下发给指定被控方
        if (this.controllersById.has(clientId)) {
            if (typeof msg.clientId !== 'string') {
                log('debug', '消息已拒绝', { 连接: this.logId(ws), 原因: '缺少目标' });
                this.sendFrame(ws, {
                    type: 'error',
                    code: 'bad_request',
                    message: 'message.clientId is required',
                });
                return;
            }

            const tid = msg.clientId;
            const clientWs = this.controlledClients.get(ws)?.get(tid);
            if (clientWs?.readyState === WebSocket.OPEN) {
                this.sendFrame(clientWs, { type: 'message', data: msg.data });
                log('debug', '消息已转发', { 控制端: this.logId(ws), 被控端: this.logId(clientWs), 字节: bytes });
            } else {
                log('debug', '消息已拒绝', { 连接: this.logId(ws), 原因: '被控端不在线' });
                this.sendFrame(ws, {
                    type: 'error',
                    code: 'client_not_found',
                    clientId: tid,
                });
            }
            return;
        }

        // 被控方消息统一上报给所属控制方
        const controllerWs = this.clientToController.get(ws);
        if (controllerWs?.readyState === WebSocket.OPEN) {
            this.sendFrame(controllerWs, {
                type: 'message',
                clientId,
                data: msg.data,
            });
            log('debug', '消息已上报', { 被控端: this.logId(ws), 控制端: this.logId(controllerWs), 字节: bytes });
        } else {
            log('debug', '消息已拒绝', { 连接: this.logId(ws), 原因: '控制端不在线' });
        }
    }

    private rejectInput(ws: ServerWebSocket<WSData>, code: number, reason: string): void {
        ws.data.rejected = true;
        log(reason === 'bad_request' ? 'debug' : 'warn', '输入已拒绝', {
            连接: this.logId(ws), 关闭码: code,
            原因: reason === 'bad_request' ? '消息格式无效'
                : reason === 'rate_limited' ? '流量超限' : '消息大小或嵌套深度超限',
        });
        try {
            this.sendFrame(ws, { type: 'error', code: reason });
        } catch {
            // Notification is best effort when the peer is already closing.
        }
        ws.close(code, reason);
    }

    onPong(ws: ServerWebSocket<WSData>): void {
        this.missedWsPongs.set(ws, 0);
    }

    onClose(ws: ServerWebSocket<WSData>, code: number): void {
        this.sockets.delete(ws);
        this.missedWsPongs.delete(ws);
        const clientId = this.wsToClientId.get(ws);
        this.wsToClientId.delete(ws);

        if (!clientId) return;

        // 控制方断开时关闭其全部被控方，避免孤立连接
        if (this.controllersById.has(clientId)) {
            this.controllersById.delete(clientId);
            const clients = this.controlledClients.get(ws);
            this.controlledClients.delete(ws);
            this.cancelIdleTimer(ws);

            if (clients) {
                for (const cWs of clients.values()) {
                    this.clientToController.delete(cWs);
                    this.sendFrame(cWs, {
                        type: 'controller_disconnected',
                        clientId,
                    });
                    cWs.close(CLOSE_CONTROLLER_DISCONNECTED, 'controller_disconnected');
                }
            }
            log(code === 1006 || code === 1011 ? 'warn' : 'info', '控制端已断开', {
                连接: this.logId(ws), 关闭码: code, 断开被控端: clients?.size ?? 0, 在线: this.sockets.size,
            });
            return;
        }

        const controllerWs = this.clientToController.get(ws);
        if (controllerWs) {
            this.clientToController.delete(ws);
            const clients = this.controlledClients.get(controllerWs);
            clients?.delete(clientId);

            if (controllerWs.readyState === WebSocket.OPEN) {
                this.sendFrame(controllerWs, {
                    type: 'client_disconnected',
                    clientId,
                });
                if (!clients || clients.size === 0) this.startIdleTimer(controllerWs);
            }
            log(code === 1006 || code === 1011 ? 'warn' : 'info', '被控端已断开', {
                连接: this.logId(ws), 控制端: this.logId(controllerWs), 关闭码: code, 在线: this.sockets.size,
            });
        }
    }

    private handlePingMessage(
        ws: ServerWebSocket<WSData>,
        message: unknown,
    ): boolean {
        if (!isJsonObject(message)) return false;
        if (message.type === 'pong') return true;
        if (message.type !== 'ping') return false;

        this.sendFrame(ws, { type: 'pong', ts: Date.now() });
        return true;
    }

    private createClientId(): string {
        // 生成短 ID，并确保当前进程内不重复
        const bytes = new Uint8Array(CLIENT_ID_BYTES);
        let clientId: string;
        do {
            crypto.getRandomValues(bytes);
            clientId = Array.from(bytes, (byte) =>
                byte.toString(16).padStart(2, '0'),
            ).join('');
        } while ([...this.wsToClientId.values()].includes(clientId));
        return clientId;
    }

    private attachController(
        ws: ServerWebSocket<WSData>,
        clientId: string,
    ) {
        this.controllersById.set(clientId, ws);
        this.controlledClients.set(ws, new Map());
        this.startIdleTimer(ws);
        log('info', '控制端已连接', { 连接: this.logId(ws), 在线: this.sockets.size });
    }

    private attachClient(
        ws: ServerWebSocket<WSData>,
        clientId: string,
        tid: string,
    ) {
        const controllerWs = this.controllersById.get(tid);
        if (!controllerWs || controllerWs.readyState !== WebSocket.OPEN) {
            this.sendFrame(ws, { type: 'error', code: 'controller_not_found' });
            ws.close(CLOSE_CONTROLLER_NOT_FOUND, 'controller_not_found');
            log('debug', '连接未建立', { 连接: this.logId(ws), 原因: '控制端不存在' });
            return;
        }

        const clients = this.controlledClients.get(controllerWs);
        if (!clients) {
            this.sendFrame(ws, { type: 'error', code: 'controller_not_found' });
            ws.close(CLOSE_CONTROLLER_NOT_FOUND, 'controller_not_found');
            log('error', '控制端配对状态缺失', {
                连接: this.logId(ws), 控制端: this.logId(controllerWs),
            });
            return;
        }

        clients.set(clientId, ws);
        this.clientToController.set(ws, controllerWs);
        this.cancelIdleTimer(controllerWs);

        this.sendFrame(ws, {
            type: 'controller_attached',
            clientId: tid,
        });
        this.sendFrame(controllerWs, { type: 'client_attached', clientId });
        log('info', '被控端已配对', {
            连接: this.logId(ws), 控制端: this.logId(controllerWs), 已配对: clients.size, 在线: this.sockets.size,
        });
    }

    private startIdleTimer(controllerWs: ServerWebSocket<WSData>) {
        // 没有被控方接入的控制方会在超时后自动关闭
        this.cancelIdleTimer(controllerWs);
        const timer = setTimeout(() => {
            this.idleTimers.delete(controllerWs);
            if (controllerWs.readyState === WebSocket.OPEN) {
                this.sendFrame(controllerWs, { type: 'idle_timeout' });
                controllerWs.close(CLOSE_IDLE_TIMEOUT, 'idle_timeout');
                log('debug', '未配对控制端空闲超时', { 连接: this.logId(controllerWs) });
            }
        }, IDLE_TIMEOUT_MS);
        this.idleTimers.set(controllerWs, timer);
    }

    private cancelIdleTimer(controllerWs: ServerWebSocket<WSData>) {
        const timer = this.idleTimers.get(controllerWs);
        if (timer) {
            clearTimeout(timer);
            this.idleTimers.delete(controllerWs);
        }
    }

}

type JsonScanResult = 'ok' | 'too_deep' | 'invalid';

const scanJsonEnvelope = (raw: string, maxDepth: number): JsonScanResult => {
    const stack: string[] = []; let inString = false; let escaped = false;
    for (const ch of raw) {
        if (inString) { if (escaped) { escaped = false; continue; } if (ch === '\\') { escaped = true; continue; } if (ch === '"') inString = false; continue; }
        if (ch === '"') { inString = true; continue; }
        if (ch === '{' || ch === '[') { if (stack.length >= maxDepth) return 'too_deep'; stack.push(ch); continue; }
        if (ch === '}' || ch === ']') { const open = stack.pop(); if ((ch === '}' && open !== '{') || (ch === ']' && open !== '[')) return 'invalid'; }
    }
    return inString || stack.length > 0 ? 'invalid' : 'ok';
};

const isJsonObject = (value: unknown): value is JsonObject =>
    typeof value === 'object' && value !== null && !Array.isArray(value);

const isMessageFrame = (value: unknown): value is MessageFrame =>
    isJsonObject(value) && value.type === 'message';

function numberFromEnv(name: string, fallback: number): number {
    const value = Number(Bun.env[name]);
    return Number.isFinite(value) && value > 0 ? value : fallback;
}

function prefixFromEnv(name: string, fallback: string): string {
    // 统一为无尾斜杠的绝对路径，根路径除外
    const value = Bun.env[name]?.trim();
    if (!value) return fallback;
    const prefixed = value.startsWith('/') ? value : `/${value}`;
    return prefixed.length > 1 ? prefixed.replace(/\/+$/, '') : prefixed;
}

function logLevelFromEnv(): LogLevel {
    if (Bun.env.VERBOSE === 'true') return 'debug';

    const level = Bun.env.LOG_LEVEL?.toLowerCase();
    if (
        level === 'debug' ||
        level === 'info' ||
        level === 'warn' ||
        level === 'error'
    ) {
        return level;
    }

    return 'info';
}

// 日志等级越高，输出优先级越高
const LOG_WEIGHT: Record<LogLevel, number> = {
    debug: 10,
    info: 20,
    warn: 30,
    error: 40,
};

const log = (
    level: LogLevel,
    event: string,
    details: Record<string, string | number> = {},
): void => {
    if (LOG_WEIGHT[level] < LOG_WEIGHT[ACTIVE_LOG_LEVEL]) return;
    const fields = Object.entries(details).map(([key, value]) =>
        `${key}=${typeof value === 'string' && /[\s\p{C}]/u.test(value)
            ? JSON.stringify(value).replace(/[\u007f-\u009f\u2028\u2029]/g, (char) =>
                `\\u${char.charCodeAt(0).toString(16).padStart(4, '0')}`)
            : value}`,
    ).join(' ');
    const line = `${new Date().toISOString()} ${level.toUpperCase().padEnd(5)} [V4] ${event}${fields ? ` | ${fields}` : ''}`;
    if (level === 'debug') console.debug(line);
    else if (level === 'warn') console.warn(line);
    else if (level === 'error') console.error(line);
    else console.log(line);
};

const handleFetch = (
    req: Request,
    server: Server<WSData>,
): Response | undefined => {
    const url = new URL(req.url);

    // 只允许在全局前缀上升级 WebSocket
    if (url.pathname !== PREFIX) {
        return new Response('Not Found', { status: 404 });
    }

    const tid =
        url.searchParams.get('targetId') ??
        url.searchParams.get('tid') ??
        undefined;
    if (server.upgrade(req, { data: { tid } })) {
        return;
    }

    return new Response('WebSocket upgrade required', { status: 426 });
};

const relay = new RelayServer();

Bun.serve<WSData>({
    hostname: '::',
    port: relay.port,
    fetch: handleFetch,
    websocket: {
        maxPayloadLength: MAX_MESSAGE_BYTES,
        backpressureLimit: OUTBOUND_BUFFER_BYTES,
        closeOnBackpressureLimit: true,
        data: {} as WSData,
        open: (ws) => relay.onOpen(ws),
        message: (ws, msg) => relay.onMessage(ws, msg),
        pong: (ws) => relay.onPong(ws),
        close: (ws, code) => relay.onClose(ws, code),
    },
});

relay.startHeartbeat();
relay.startWsPing();
log('info', '中继已启动', { 端口: relay.port, 路径: PREFIX, 心跳间隔秒: HEARTBEAT_MS / 1000 });
