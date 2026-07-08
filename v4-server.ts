import type { Server, ServerWebSocket } from 'bun';

const PORT = numberFromEnv('PORT', 9998);
const HEARTBEAT_MS = numberFromEnv('HEARTBEAT_INTERVAL', 30_000);
const WS_PING_MS = numberFromEnv('WS_PING_INTERVAL', 10_000);
const MAX_MISSED_WS_PONGS = numberFromEnv('MAX_MISSED_WS_PONGS', 3);
const IDLE_TIMEOUT_MS = numberFromEnv('IDLE_TIMEOUT', 5 * 60_000);
const HTTP_TIMEOUT_MS = numberFromEnv('HTTP_TIMEOUT', 30_000);
const MESSAGE_PATHS = pathsFromEnv('MESSAGE_PATHS', [
    '/message',
    '/v4/message',
]);
const CLOSE_CONTROLLER_DISCONNECTED = 4000;
const CLOSE_CONTROLLER_NOT_FOUND = 4001;
const CLOSE_IDLE_TIMEOUT = 4002;
const ACTIVE_LOG_LEVEL = logLevelFromEnv();
const CLIENT_ID_BYTES = 4;

interface WSData {
    tid?: string;
}

type JsonObject = Record<string, unknown>;
type LogLevel = 'debug' | 'info' | 'warn' | 'error';

interface MessageFrame {
    type: 'message';
    clientId?: string;
    data?: unknown;
}

interface HttpMessageFrame {
    type: 'message';
    clientId: string;
    data?: unknown;
}

interface RpcRequest {
    t: 'req';
    reqId: string;
    m: string;
}

interface RpcResponse {
    t: 'resp';
    reqId: string;
    result?: unknown;
    error?: string;
}

interface PendingEntry {
    controllerWs: ServerWebSocket<WSData>;
    clientId: string;
    timer: Timer;
    finish: (status: number, payload: unknown) => void;
}

class RelayServer {
    readonly port: number;
    private sockets = new Set<ServerWebSocket<WSData>>();
    private wsToClientId = new Map<ServerWebSocket<WSData>, string>();
    private controllersById = new Map<string, ServerWebSocket<WSData>>();
    private controllerBySecret = new Map<string, ServerWebSocket<WSData>>();
    private controllerWsToSecret = new Map<ServerWebSocket<WSData>, string>();
    private controlledClients = new Map<
        ServerWebSocket<WSData>,
        Map<string, ServerWebSocket<WSData>>
    >();
    private clientToController = new Map<
        ServerWebSocket<WSData>,
        ServerWebSocket<WSData>
    >();
    private idleTimers = new Map<ServerWebSocket<WSData>, Timer>();
    private pendingRequests = new Map<string, PendingEntry>();
    private missedWsPongs = new Map<ServerWebSocket<WSData>, number>();
    private heartbeatTimer?: Timer;
    private wsPingTimer?: Timer;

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

    controllerByApiKey(apiKey: string): ServerWebSocket<WSData> | undefined {
        const controllerWs = this.controllerBySecret.get(apiKey);
        if (controllerWs?.readyState === WebSocket.OPEN) return controllerWs;
    }

    controlledClient(
        controllerWs: ServerWebSocket<WSData>,
        clientId: string,
    ): ServerWebSocket<WSData> | undefined {
        const clientWs = this.controlledClients.get(controllerWs)?.get(clientId);
        if (clientWs?.readyState === WebSocket.OPEN) return clientWs;
    }

    hasPendingRequest(
        controllerWs: ServerWebSocket<WSData>,
        clientId: string,
        requestId: string,
    ): boolean {
        return this.pendingRequests.has(
            this.requestKey(controllerWs, clientId, requestId),
        );
    }

    waitPendingRequest(
        controllerWs: ServerWebSocket<WSData>,
        clientId: string,
        requestId: string,
    ): Promise<Response> {
        const key = this.requestKey(controllerWs, clientId, requestId);
        return new Promise<Response>((resolve) => {
            const timer = setTimeout(() => {
                this.pendingRequests.delete(key);
                log(
                    'warn',
                    `HTTP等待超时 控制方=${this.clientIdOf(controllerWs)} 被控方=${clientId} 请求=${requestId}`,
                );
                resolve(this.json(504, { ok: false, error: 'request_timeout' }));
            }, HTTP_TIMEOUT_MS);

            this.pendingRequests.set(key, {
                controllerWs,
                clientId,
                timer,
                finish: (status, payload) => {
                    clearTimeout(timer);
                    this.pendingRequests.delete(key);
                    resolve(this.json(status, payload));
                },
            });
        });
    }

    sendFrame(ws: ServerWebSocket<WSData>, payload: JsonObject): void {
        ws.send(JSON.stringify(payload));
    }

    clientIdOf(ws: ServerWebSocket<WSData>): string {
        return this.wsToClientId.get(ws) ?? '-';
    }

    describeData(data: unknown): string {
        if (!isJsonObject(data)) return '操作=- 请求=-';
        const op = typeof data.m === 'string' ? data.m : '-';
        const reqId = typeof data.reqId === 'string' ? data.reqId : '-';
        return `操作=${op} 请求=${reqId}`;
    }

    json(status: number, payload: unknown): Response {
        const headers: Record<string, string> = {
            'access-control-allow-origin': '*',
            'access-control-allow-methods': 'POST, OPTIONS',
            'access-control-allow-headers': 'content-type, apikey, x-apikey',
        };
        if (payload === undefined) {
            return new Response(null, { status, headers });
        }
        headers['content-type'] = 'application/json; charset=utf-8';
        return new Response(JSON.stringify(payload), { status, headers });
    }

    private broadcastHeartbeat(): void {
        const payload = JSON.stringify({ type: 'heartbeat' });
        for (const ws of this.sockets) {
            if (ws.readyState !== WebSocket.OPEN) continue;
            ws.send(payload);
        }
    }

    private pingConnections(): void {
        for (const ws of this.sockets) {
            if (ws.readyState !== WebSocket.OPEN) continue;

            const missed = this.missedWsPongs.get(ws) ?? 0;
            if (missed >= MAX_MISSED_WS_PONGS) {
                log(
                    'warn',
                    `WS探活超时 连接=${this.clientIdOf(ws)} 未响应=${missed}`,
                );
                ws.terminate();
                continue;
            }

            this.missedWsPongs.set(ws, missed + 1);
            ws.ping();
        }
    }

    onOpen(ws: ServerWebSocket<WSData>): void {
        const clientId = this.createClientId();
        const secret = Bun.randomUUIDv7();
        this.sendFrame(ws, { type: 'hello', clientId, apikey: secret, secret });

        this.sockets.add(ws);
        this.wsToClientId.set(ws, clientId);
        this.missedWsPongs.set(ws, 0);

        if (ws.data.tid) {
            this.attachClient(ws, clientId, ws.data.tid);
        } else {
            this.attachController(ws, clientId, secret);
        }
    }

    onMessage(
        ws: ServerWebSocket<WSData>,
        message: string | Buffer<ArrayBuffer>,
    ) {
        let parsed: unknown;
        try {
            parsed = JSON.parse(message.toString());
        } catch {
            log('warn', `WS JSON无效 连接=${this.clientIdOf(ws)}`);
            return;
        }
        if (this.handlePingMessage(ws, parsed)) return;
        if (!isMessageFrame(parsed)) {
            log(
                'debug',
                `WS忽略帧 连接=${this.clientIdOf(ws)} 类型=${describeFrameType(parsed)}`,
            );
            return;
        }
        const msg = parsed;

        const clientId = this.wsToClientId.get(ws);
        if (!clientId) return;

        if (this.controllersById.has(clientId)) {
            if (typeof msg.clientId !== 'string') {
                log('warn', `WS目标缺失 控制方=${clientId}`);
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
                log(
                    'info',
                    `WS转发 控制方=${clientId} 被控方=${tid} ${this.describeData(msg.data)}`,
                );
            } else {
                log('warn', `WS被控方不存在 控制方=${clientId} 被控方=${tid}`);
                this.sendFrame(ws, {
                    type: 'error',
                    code: 'client_not_found',
                    clientId: tid,
                });
            }
            return;
        }

        const controllerWs = this.clientToController.get(ws);
        if (controllerWs?.readyState === WebSocket.OPEN) {
            this.sendFrame(controllerWs, {
                type: 'message',
                clientId,
                data: msg.data,
            });
            this.resolvePending(controllerWs, clientId, msg.data);
            log(
                'info',
                `WS上报 被控方=${clientId} 控制方=${this.clientIdOf(controllerWs)} ${this.describeData(msg.data)}`,
            );
        } else {
            log('warn', `WS控制方缺失 被控方=${clientId}`);
        }
    }

    onPong(ws: ServerWebSocket<WSData>): void {
        this.missedWsPongs.set(ws, 0);
    }

    onClose(ws: ServerWebSocket<WSData>, code: number, reason: string): void {
        this.sockets.delete(ws);
        this.missedWsPongs.delete(ws);
        const clientId = this.wsToClientId.get(ws);
        this.wsToClientId.delete(ws);

        if (!clientId) return;

        if (this.controllersById.has(clientId)) {
            this.controllersById.delete(clientId);
            const secret = this.controllerWsToSecret.get(ws);
            if (secret) this.controllerBySecret.delete(secret);
            this.controllerWsToSecret.delete(ws);
            const clients = this.controlledClients.get(ws);
            this.controlledClients.delete(ws);
            this.cancelIdleTimer(ws);
            this.rejectPendingForController(ws, new Error('controller_disconnected'));

            if (clients) {
                for (const [cId, cWs] of clients) {
                    this.clientToController.delete(cWs);
                    this.sendFrame(cWs, {
                        type: 'controller_disconnected',
                        clientId,
                    });
                    cWs.close(CLOSE_CONTROLLER_DISCONNECTED, 'controller_disconnected');
                    log('info', `踢出被控方 被控方=${cId} 控制方=${clientId}`);
                }
            }
            log(
                'info',
                `控制方断开 控制方=${clientId} 码=${code} 原因=${reason || '-'} 踢出=${clients?.size ?? 0}`,
            );
            return;
        }

        const controllerWs = this.clientToController.get(ws);
        if (controllerWs) {
            this.clientToController.delete(ws);
            const clients = this.controlledClients.get(controllerWs);
            clients?.delete(clientId);
            this.rejectPendingForClient(
                controllerWs,
                clientId,
                new Error('client_disconnected'),
            );

            if (controllerWs.readyState === WebSocket.OPEN) {
                this.sendFrame(controllerWs, {
                    type: 'client_disconnected',
                    clientId,
                });
                if (!clients || clients.size === 0) this.startIdleTimer(controllerWs);
            }
            log(
                'info',
                `被控方断开 被控方=${clientId} 控制方=${this.clientIdOf(controllerWs)} 码=${code} 原因=${reason || '-'}`,
            );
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
        secret: string,
    ) {
        this.controllersById.set(clientId, ws);
        this.controllerBySecret.set(secret, ws);
        this.controllerWsToSecret.set(ws, secret);
        this.controlledClients.set(ws, new Map());
        this.startIdleTimer(ws);
        log('info', `控制方连接 控制方=${clientId}`);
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
            log(
                'warn',
                `被控方拒绝 被控方=${clientId} 目标=${tid} 原因=控制方不存在`,
            );
            return;
        }

        const clients = this.controlledClients.get(controllerWs);
        if (!clients) {
            this.sendFrame(ws, { type: 'error', code: 'controller_not_found' });
            ws.close(CLOSE_CONTROLLER_NOT_FOUND, 'controller_not_found');
            log(
                'error',
                `被控方拒绝 被控方=${clientId} 目标=${tid} 原因=控制方映射缺失`,
            );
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
        log(
            'info',
            `被控方接入 被控方=${clientId} 控制方=${tid} 总数=${clients.size}`,
        );
    }

    private startIdleTimer(controllerWs: ServerWebSocket<WSData>) {
        this.cancelIdleTimer(controllerWs);
        const clientId = this.wsToClientId.get(controllerWs);
        const timer = setTimeout(() => {
            this.idleTimers.delete(controllerWs);
            if (controllerWs.readyState === WebSocket.OPEN) {
                this.sendFrame(controllerWs, { type: 'idle_timeout' });
                controllerWs.close(CLOSE_IDLE_TIMEOUT, 'idle_timeout');
                log('warn', `控制方空闲超时 控制方=${clientId ?? '-'}`);
            }
        }, IDLE_TIMEOUT_MS);
        this.idleTimers.set(controllerWs, timer);
        log('debug', `空闲计时开始 控制方=${clientId ?? '-'}`);
    }

    private cancelIdleTimer(controllerWs: ServerWebSocket<WSData>) {
        const timer = this.idleTimers.get(controllerWs);
        if (timer) {
            clearTimeout(timer);
            this.idleTimers.delete(controllerWs);
            log('debug', `空闲计时取消 控制方=${this.clientIdOf(controllerWs)}`);
        }
    }

    private resolvePending(
        controllerWs: ServerWebSocket<WSData>,
        clientId: string,
        data: unknown,
    ) {
        if (!isRpcResponse(data)) return;

        const requestId = data.reqId;
        const key = this.requestKey(controllerWs, clientId, requestId);
        const entry = this.pendingRequests.get(key);
        if (entry) {
            clearTimeout(entry.timer);
            this.pendingRequests.delete(key);
            if (typeof data.error === 'string') {
                entry.finish(200, { ok: false, error: data.error });
            } else {
                entry.finish(200, { ok: true, result: data.result });
            }
            log(
                'info',
                `HTTP请求完成 控制方=${this.clientIdOf(controllerWs)} 被控方=${clientId} 请求=${requestId}`,
            );
        }
    }

    private rejectPendingForController(
        controllerWs: ServerWebSocket<WSData>,
        err: Error,
    ) {
        for (const [key, entry] of this.pendingRequests) {
            if (entry.controllerWs !== controllerWs) continue;
            clearTimeout(entry.timer);
            this.pendingRequests.delete(key);
            entry.finish(504, { ok: false, error: err.message });
            log(
                'warn',
                `HTTP请求中断 控制方=${this.clientIdOf(controllerWs)} 被控方=${entry.clientId} 原因=${err.message}`,
            );
        }
    }

    private rejectPendingForClient(
        controllerWs: ServerWebSocket<WSData>,
        clientId: string,
        err: Error,
    ) {
        for (const [key, entry] of this.pendingRequests) {
            if (entry.controllerWs !== controllerWs || entry.clientId !== clientId)
                continue;
            clearTimeout(entry.timer);
            this.pendingRequests.delete(key);
            entry.finish(504, { ok: false, error: err.message });
            log(
                'warn',
                `HTTP请求中断 控制方=${this.clientIdOf(controllerWs)} 被控方=${clientId} 原因=${err.message}`,
            );
        }
    }

    private requestKey(
        controllerWs: ServerWebSocket<WSData>,
        clientId: string,
        requestId: string,
    ) {
        const cid = this.wsToClientId.get(controllerWs) ?? '?';
        return `${cid}\u0000${clientId}\u0000${requestId}`;
    }
}

const isJsonObject = (value: unknown): value is JsonObject =>
    typeof value === 'object' && value !== null && !Array.isArray(value);

const isMessageFrame = (value: unknown): value is MessageFrame =>
    isJsonObject(value) && value.type === 'message';

const isHttpMessageFrame = (value: unknown): value is HttpMessageFrame =>
    isMessageFrame(value) &&
    typeof value.clientId === 'string' &&
    value.clientId.length > 0;

const isRpcRequest = (data: unknown): data is RpcRequest =>
    isJsonObject(data) &&
    data.t === 'req' &&
    typeof data.reqId === 'string' &&
    data.reqId.length > 0 &&
    typeof data.m === 'string' &&
    data.m.length > 0;

const isRpcResponse = (data: unknown): data is RpcResponse =>
    isJsonObject(data) &&
    data.t === 'resp' &&
    typeof data.reqId === 'string' &&
    data.reqId.length > 0 &&
    ('result' in data || typeof data.error === 'string');

const describeFrameType = (value: unknown): string => {
    if (!isJsonObject(value)) return '-';
    return typeof value.type === 'string' ? value.type : '-';
};

function numberFromEnv(name: string, fallback: number): number {
    const value = Number(Bun.env[name]);
    return Number.isFinite(value) && value > 0 ? value : fallback;
}

function pathsFromEnv(name: string, fallback: string[]): Set<string> {
    const rawValue = Bun.env[name];
    if (!rawValue) return new Set(fallback);

    const paths = rawValue
        .split(',')
        .map((path) => path.trim())
        .filter((path) => path.length > 0 && path.startsWith('/'));

    return new Set(paths.length > 0 ? paths : fallback);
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

const LOG_WEIGHT: Record<LogLevel, number> = {
    debug: 10,
    info: 20,
    warn: 30,
    error: 40,
};

const log = (level: LogLevel, message: string): void => {
    if (LOG_WEIGHT[level] < LOG_WEIGHT[ACTIVE_LOG_LEVEL]) return;

    const line = `[V4] ${message}`;
    if (level === 'debug') {
        console.debug(line);
        return;
    }
    if (level === 'warn') {
        console.warn(line);
        return;
    }
    if (level === 'error') {
        console.error(line);
        return;
    }
    console.log(line);
};

const handleFetch = async (
    relay: RelayServer,
    req: Request,
    server: Server<WSData>,
): Promise<Response | undefined> => {
    const url = new URL(req.url);

    const tid =
        url.searchParams.get('targetId') ?? url.searchParams.get('tid') ?? undefined;
    if (server.upgrade(req, { data: { tid } })) {
        log(
            'debug',
            `WS升级 角色=${tid ? '被控方' : '控制方'} 目标=${tid ?? '-'}`,
        );
        return;
    }

    const path = url.pathname;
    if (!MESSAGE_PATHS.has(path)) {
        return relay.json(404, { ok: false, error: 'not_found' });
    }
    if (req.method === 'OPTIONS') {
        return relay.json(204, undefined);
    }
    if (req.method !== 'POST') {
        log('warn', `HTTP方法无效 方法=${req.method} 路径=${path}`);
        return relay.json(405, { ok: false, error: 'method_not_allowed' });
    }

    const apiKey = req.headers.get('apikey') ?? req.headers.get('x-apikey');
    const controllerWs = apiKey ? relay.controllerByApiKey(apiKey) : undefined;
    if (!controllerWs) {
        log('warn', `HTTP未鉴权 路径=${path}`);
        return relay.json(401, { ok: false, error: 'unauthorized' });
    }

    let body: unknown;
    try {
        body = await req.json();
    } catch {
        log('warn', `HTTP JSON无效 控制方=${relay.clientIdOf(controllerWs)}`);
        return relay.json(400, { ok: false, error: 'invalid_json' });
    }
    if (!isHttpMessageFrame(body)) {
        log('warn', `HTTP帧无效 控制方=${relay.clientIdOf(controllerWs)}`);
        return relay.json(400, { ok: false, error: 'bad_request' });
    }

    const { clientId, data } = body;
    if (!isRpcRequest(data)) {
        log(
            'warn',
            `HTTP RPC请求无效 控制方=${relay.clientIdOf(controllerWs)} 被控方=${clientId}`,
        );
        return relay.json(400, { ok: false, error: 'bad_request' });
    }
    const requestId = data.reqId;

    const clientWs = relay.controlledClient(controllerWs, clientId);
    if (!clientWs) {
        log(
            'warn',
            `HTTP被控方不存在 控制方=${relay.clientIdOf(controllerWs)} 被控方=${clientId}`,
        );
        return relay.json(404, { ok: false, error: 'client_not_found' });
    }

    if (relay.hasPendingRequest(controllerWs, clientId, requestId)) {
        log(
            'warn',
            `HTTP请求重复 控制方=${relay.clientIdOf(controllerWs)} 被控方=${clientId} 请求=${requestId}`,
        );
        return relay.json(409, { ok: false, error: 'duplicate_request' });
    }

    const response = relay.waitPendingRequest(controllerWs, clientId, requestId);
    relay.sendFrame(clientWs, { type: 'message', data });
    log(
        'info',
        `HTTP转发等待 控制方=${relay.clientIdOf(controllerWs)} 被控方=${clientId} 请求=${requestId} ${relay.describeData(data)}`,
    );
    return response;
};

const relay = new RelayServer();

Bun.serve<WSData>({
    hostname: '::',
    port: relay.port,
    fetch: (req, server) => handleFetch(relay, req, server),
    websocket: {
        data: {} as WSData,
        open: (ws) => relay.onOpen(ws),
        message: (ws, msg) => relay.onMessage(ws, msg),
        pong: (ws) => relay.onPong(ws),
        close: (ws, code, reason) => relay.onClose(ws, code, reason),
    },
});

relay.startHeartbeat();
relay.startWsPing();
log('info', `服务启动 端口=${relay.port}`);
