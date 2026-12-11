import { EventEmitter } from 'node:events';
import { createServer } from 'node:http';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { WebSocket } from 'ws';
import {
    AIR_HOCKEY_WS_PATH, HEARTBEAT_MS, MAX_BUFFERED, OVER_CODE, REFUSED_CODE, TICKET_MS, attachAirHockeyWs, serveAirHockeyWs,
} from './airHockeyWs.js';

/** A ws stand-in: what it sent and how it closed. */
const fakeWs = () => {
    const ws = new EventEmitter();
    Object.assign(ws, {
        readyState: WebSocket.OPEN,
        bufferedAmount: 0,
        sent: [],
        send: vi.fn((d) => ws.sent.push(d)),
        close: vi.fn((code, reason) => { ws.readyState = WebSocket.CLOSED; ws.closed = [code, reason]; ws.emit('close'); }),
        terminate: vi.fn(() => { ws.readyState = WebSocket.CLOSED; ws.emit('close'); }),
        ping: vi.fn(),
    });
    return ws;
};

const fakeHost = () => ({ join: vi.fn(), receive: vi.fn(), leave: vi.fn() });
const tick = () => new Promise((r) => setTimeout(r, 0));
const PLAYER = { sessionId: 's1', userId: '7', name: 'Ana', bots: 2 };

afterEach(() => vi.useRealTimers());

describe('air hockey over its own WebSocket', () => {
    it('lets a tab in on its ticket: the name first, then its frames both ways', async () => {
        const ws = fakeWs();
        const host = fakeHost();
        const admit = vi.fn(async () => PLAYER);
        serveAirHockeyWs(ws, { host, admit });
        ws.emit('message', Buffer.from(JSON.stringify({ ticket: 'T' })), false);
        await tick();
        expect(admit).toHaveBeenCalledWith('T');
        expect(ws.sent).toEqual([JSON.stringify({ name: 'Ana' })]);
        const [id, sessionId, name, send, opts] = host.join.mock.calls[0];
        expect([sessionId, name, opts.bots, opts.userId]).toEqual(['s1', 'Ana', 2, '7']);
        // The game's frames go out as they are; the tab's come in, texts as strings.
        const snap = new ArrayBuffer(8);
        send(snap);
        send('{"t":"roster"}');
        expect(ws.sent.slice(1)).toEqual([snap, '{"t":"roster"}']);
        const input = Buffer.from([1, 2, 3, 4, 5]);
        ws.emit('message', input, true);
        ws.emit('message', Buffer.from('{"t":"join"}'), false);
        expect(host.receive.mock.calls).toEqual([[id, input], [id, '{"t":"join"}']]);
        ws.emit('close');
        expect(host.leave).toHaveBeenCalledWith(id);
    });

    it('drops snapshots while the socket is backed up, never texts', async () => {
        const ws = fakeWs();
        const host = fakeHost();
        serveAirHockeyWs(ws, { host, admit: async () => PLAYER });
        ws.emit('message', Buffer.from('{"ticket":"T"}'), false);
        await tick();
        const send = host.join.mock.calls[0][3];
        ws.bufferedAmount = MAX_BUFFERED + 1;
        send(new ArrayBuffer(8));
        send('{"t":"goal"}');
        expect(ws.sent.slice(1)).toEqual(['{"t":"goal"}']);
    });

    it('refuses a tab without a good ticket, with the reason, and never joins it', async () => {
        for (const [msg, isBinary, error] of [
            ['{"ticket":"bad"}', false, 'No game running'],
            ['not json', false, 'Invalid ticket'],
            ['\u0001', true, 'No ticket'],
        ]) {
            const ws = fakeWs();
            const host = fakeHost();
            serveAirHockeyWs(ws, { host, admit: async () => ({ error: 'No game running' }) });
            ws.emit('message', Buffer.from(msg), isBinary);
            await tick();
            expect(ws.sent).toEqual([JSON.stringify({ error })]);
            expect(ws.closed).toEqual([REFUSED_CODE, error]);
            expect(host.join).not.toHaveBeenCalled();
        }
    });

    it('closes a tab that sends no ticket in time, and one that stops answering pings', () => {
        vi.useFakeTimers();
        const quiet = fakeWs();
        serveAirHockeyWs(quiet, { host: fakeHost(), admit: async () => PLAYER });
        vi.advanceTimersByTime(TICKET_MS);
        expect(quiet.closed).toEqual([REFUSED_CODE, 'No ticket']);

        const gone = fakeWs();
        serveAirHockeyWs(gone, { host: fakeHost(), admit: async () => PLAYER, ticketMs: 1e9 });
        vi.advanceTimersByTime(HEARTBEAT_MS);
        expect(gone.ping).toHaveBeenCalledTimes(1);
        gone.emit('pong');
        vi.advanceTimersByTime(HEARTBEAT_MS);
        expect(gone.terminate).not.toHaveBeenCalled();
        vi.advanceTimersByTime(HEARTBEAT_MS);
        expect(gone.terminate).toHaveBeenCalled();
    });

    it('sends a tab off with its reason as the close', async () => {
        const ws = fakeWs();
        const host = fakeHost();
        serveAirHockeyWs(ws, { host, admit: async () => PLAYER });
        ws.emit('message', Buffer.from('{"ticket":"T"}'), false);
        await tick();
        host.join.mock.calls[0][4].over('elsewhere');
        expect(ws.closed).toEqual([OVER_CODE, 'elsewhere']);
    });

    it('takes the upgrades on its own path over HTTP, a real round trip', async () => {
        const server = createServer();
        const host = fakeHost();
        attachAirHockeyWs(server, { host, admit: async () => PLAYER });
        await new Promise((r) => server.listen(0, r));
        const { port } = server.address();
        const ws = new WebSocket(`ws://localhost:${port}${AIR_HOCKEY_WS_PATH}`);
        await new Promise((r) => ws.once('open', r));
        ws.send(JSON.stringify({ ticket: 'T' }));
        const answer = await new Promise((r) => ws.once('message', (d) => r(d.toString())));
        expect(JSON.parse(answer)).toEqual({ name: 'Ana' });
        ws.close();
        await new Promise((r) => ws.once('close', r));
        await new Promise((r) => server.close(r));
    });
});
