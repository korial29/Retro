import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { OVER_CODE, Unreachable, joinGameWs } from './gameWs';

/** A browser WebSocket stand-in: the last one made, what it sent, and the server's side to play. */
class FakeWs {
  static OPEN = 1;
  static last: FakeWs;
  readyState = 0;
  binaryType = 'blob';
  sent: unknown[] = [];
  onopen: (() => void) | null = null;
  onmessage: ((e: { data: unknown }) => void) | null = null;
  onclose: ((e: { code: number; reason: string }) => void) | null = null;
  constructor(public url: URL) {
    FakeWs.last = this;
  }
  send(d: unknown) {
    this.sent.push(d);
  }
  close() {}
  open() {
    this.readyState = 1;
    this.onopen?.();
  }
  message(data: unknown) {
    this.onmessage?.({ data });
  }
  shut(code = 1006, reason = '') {
    this.readyState = 3;
    this.onclose?.({ code, reason });
  }
}

const hooks = () => ({ over: vi.fn(), lost: vi.fn() });

beforeEach(() => vi.stubGlobal('WebSocket', FakeWs));
afterEach(() => {
  vi.unstubAllGlobals();
  vi.useRealTimers();
});

describe('joinGameWs', () => {
  it('sends the ticket, resolves with the answer, hands the game what came before it took the socket', async () => {
    vi.useFakeTimers();
    const h = hooks();
    const joined = joinGameWs<{ name: string }>('/ws/airhockey', 'T', h);
    const ws = FakeWs.last;
    expect(ws.url.pathname).toBe('/ws/airhockey');
    expect(ws.url.protocol).toBe('ws:');
    expect(ws.binaryType).toBe('arraybuffer');
    ws.open();
    expect(ws.sent).toEqual([JSON.stringify({ ticket: 'T' })]);
    ws.message('{"name":"Ana"}');
    const g = await joined;
    expect(g.answer).toEqual({ name: 'Ana' });
    // A snapshot before the game took the socket: kept, then delivered once it opens.
    const snap = new ArrayBuffer(8);
    ws.message(snap);
    const s = g.take();
    const got: unknown[] = [];
    s.onopen = vi.fn();
    s.onmessage = e => got.push(e.data);
    vi.runAllTimers();
    expect(s.onopen).toHaveBeenCalled();
    expect(got).toEqual([snap]);
    ws.message('{"t":"roster"}');
    expect(got).toEqual([snap, '{"t":"roster"}']);
    s.send('{"t":"join"}');
    expect(ws.sent.at(-1)).toBe('{"t":"join"}');
  });

  it('tells a send-off from a lost connection', async () => {
    for (const [code, reason, called] of [
      [OVER_CODE, 'elsewhere', 'over'],
      [1006, '', 'lost'],
    ] as const) {
      const h = hooks();
      const joined = joinGameWs('/ws/airhockey', 'T', h);
      const ws = FakeWs.last;
      ws.open();
      ws.message('{"name":"Ana"}');
      const s = (await joined).take();
      s.onclose = vi.fn();
      ws.shut(code, reason);
      expect(s.onclose).toHaveBeenCalled();
      if (called === 'over') expect(h.over).toHaveBeenCalledWith('elsewhere');
      else expect(h.lost).toHaveBeenCalled();
      expect(called === 'over' ? h.lost : h.over).not.toHaveBeenCalled();
    }
  });

  it("fails with the server's reason, and as Unreachable when it never opened", async () => {
    const h = hooks();
    const refused = joinGameWs('/ws/airhockey', 'T', h);
    FakeWs.last.open();
    FakeWs.last.message('{"error":"No game running"}');
    FakeWs.last.shut(4001, 'No game running');
    await expect(refused).rejects.toThrow('No game running');
    expect(h.lost).not.toHaveBeenCalled();

    const blocked = joinGameWs('/ws/airhockey', 'T', hooks());
    FakeWs.last.shut();
    await expect(blocked).rejects.toBeInstanceOf(Unreachable);
  });
});
