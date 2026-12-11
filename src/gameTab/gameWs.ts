import type { TabSocket } from './gameSocket';

/** Close code from the server: the game is over for this tab, why ('ended', 'elsewhere') as the reason. */
export const OVER_CODE = 4000;

/** The WebSocket could not open (a proxy that does not pass it): play over Socket.io instead. */
export class Unreachable extends Error {}

type Frame = string | ArrayBuffer;

export interface GameWs<T> {
  /** The server's answer to the ticket. */
  answer: T;
  /** The game's socket: it opens on the next turn, with what arrived before it was taken. */
  take(): TabSocket;
}

/**
 * A game tab's own WebSocket on `path` (server/utils/airHockeyWs.js): sends the ticket, resolves
 * with the server's answer, then carries the game's frames. `over(reason)` when the server sends the
 * tab off, `lost()` when the connection drops after that.
 */
export const joinGameWs = <T>(
  path: string,
  ticket: string,
  { over, lost }: { over: (reason: string) => void; lost: () => void },
): Promise<GameWs<T>> =>
  new Promise((resolve, reject) => {
    const url = new URL(path, location.href);
    url.protocol = url.protocol === 'https:' ? 'wss:' : 'ws:';
    const ws = new WebSocket(url);
    ws.binaryType = 'arraybuffer';
    let opened = false;
    let answered = false;
    let closed = false;
    const early: Frame[] = [];
    const s: TabSocket = {
      binaryType: 'arraybuffer',
      onopen: null,
      onclose: null,
      onmessage: null,
      send: data => {
        if (ws.readyState === WebSocket.OPEN) ws.send(data);
      },
      close: () => {
        closed = true;
        ws.close(1000);
      },
    };
    ws.onopen = () => {
      opened = true;
      ws.send(JSON.stringify({ ticket }));
    };
    ws.onmessage = (e: MessageEvent<Frame>) => {
      if (answered) {
        if (s.onmessage) s.onmessage({ data: e.data });
        else early.push(e.data);
        return;
      }
      answered = true;
      let res: (T & { error?: string }) | undefined;
      try {
        res = JSON.parse(e.data as string);
      } catch {
        /* refused below */
      }
      if (!res || res.error) {
        // The server closes it next: nothing to tell then.
        closed = true;
        reject(new Error(res?.error ?? 'No answer'));
        return;
      }
      resolve({
        answer: res,
        take: () => {
          // The game sets its handlers as it mounts: open on the next turn.
          setTimeout(() => {
            if (closed) return;
            s.onopen?.();
            early.splice(0).forEach(data => s.onmessage?.({ data }));
          }, 0);
          return s;
        },
      });
    };
    ws.onclose = (e: CloseEvent) => {
      if (!answered) {
        reject(opened ? new Error('No answer') : new Unreachable('The WebSocket did not open'));
        return;
      }
      if (closed) return;
      closed = true;
      s.onclose?.();
      if (e.code === OVER_CODE) over(e.reason);
      else lost();
    };
  });
