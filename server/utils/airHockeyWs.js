// Air Hockey's own WebSocket: the game tab's frames without Socket.io. Socket.io sends a binary
// event as two messages (a JSON header, then the bytes): 120 a second per player at 60 snapshots.
// Here a snapshot is one message, and the game speaks WebSocket as it is. The tab sends its ticket
// first; the answer is the session's name for it (or an error), then the game's frames both ways.
// The Socket.io path (airhockey:join, airhockey:frame) stays for a tab whose WebSocket cannot open.
import { WebSocket, WebSocketServer } from 'ws';
import { MAX_FRAME } from './airHockey.js';

export const AIR_HOCKEY_WS_PATH = '/ws/airhockey';

/** Past this many bytes waiting in a socket, its snapshots are dropped: the next one replaces them. */
export const MAX_BUFFERED = 64 * 1024;

/** A ping every HEARTBEAT_MS: a tab that has not answered the previous one is dropped. */
export const HEARTBEAT_MS = 5000;

/** A tab that has not sent its ticket by then is closed. */
export const TICKET_MS = 10000;

/** Close code: the game is over for this tab, the reason ('ended', 'elsewhere') as the close reason. */
export const OVER_CODE = 4000;

/** Close code: the ticket was missing, wrong, or the game is not on. */
export const REFUSED_CODE = 4001;

let next = 0;

/**
 * Serves one game tab's WebSocket. `admit(ticket)` resolves to { sessionId, userId, name, bots }
 * or { error }. Its frames go to `host` (createAirHockeyHost) under an id of its own.
 */
export const serveAirHockeyWs = (ws, { host, admit, heartbeatMs = HEARTBEAT_MS, ticketMs = TICKET_MS }) => {
    const id = `ws:${++next}`;
    /** 'ticket': waiting for it, 'check': admit() running, 'in': playing. */
    let state = 'ticket';
    let alive = true;

    const send = (frame) => {
        if (ws.readyState !== WebSocket.OPEN) return;
        if (typeof frame !== 'string' && ws.bufferedAmount > MAX_BUFFERED) return;
        ws.send(frame);
    };
    const refuse = (error) => {
        if (ws.readyState !== WebSocket.OPEN) return;
        ws.send(JSON.stringify({ error }));
        ws.close(REFUSED_CODE, error.slice(0, 100));
    };

    const late = setTimeout(() => state === 'ticket' && refuse('No ticket'), ticketMs);
    const beat = setInterval(() => {
        if (!alive) return ws.terminate();
        alive = false;
        ws.ping();
    }, heartbeatMs);
    ws.on('pong', () => { alive = true; });

    ws.on('message', async (data, isBinary) => {
        if (state === 'in') return host.receive(id, isBinary ? data : data.toString());
        if (state === 'check') return;
        clearTimeout(late);
        if (isBinary) return refuse('No ticket');
        state = 'check';
        let ticket;
        try { ticket = JSON.parse(data.toString())?.ticket; } catch { /* refused below */ }
        let r;
        try { r = typeof ticket === 'string' ? await admit(ticket) : { error: 'Invalid ticket' }; } catch (e) { r = { error: e.message }; }
        if (ws.readyState !== WebSocket.OPEN) return;
        if (!r || r.error) return refuse(r?.error ?? 'No answer');
        // The answer first: the game's own frames follow it.
        ws.send(JSON.stringify({ name: r.name }));
        state = 'in';
        host.join(id, r.sessionId, r.name, send, {
            bots: r.bots ?? 0,
            userId: r.userId,
            over: (reason) => ws.readyState === WebSocket.OPEN && ws.close(OVER_CODE, reason),
        });
    });

    ws.on('close', () => {
        clearTimeout(late);
        clearInterval(beat);
        host.leave(id);
    });
    ws.on('error', () => {});
};

/** Takes the upgrades on AIR_HOCKEY_WS_PATH off `httpServer`; Socket.io keeps its own path. */
export const attachAirHockeyWs = (httpServer, opts) => {
    const wss = new WebSocketServer({ noServer: true, maxPayload: MAX_FRAME, perMessageDeflate: false });
    httpServer.on('upgrade', (req, socket, head) => {
        let path;
        try { path = new URL(req.url ?? '', 'http://x').pathname; } catch { return; }
        if (path !== AIR_HOCKEY_WS_PATH) return;
        wss.handleUpgrade(req, socket, head, (ws) => serveAirHockeyWs(ws, opts));
    });
    return wss;
};
