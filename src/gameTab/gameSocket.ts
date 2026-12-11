import type { Socket } from 'socket.io-client';

/** The games played in a tab of their own: their Socket.io events go by this prefix. */
export type TabGame = 'tinyfps' | 'airhockey';

/** What both games take as a socket: a WebSocket-like object. */
export interface TabSocket {
  binaryType: 'arraybuffer';
  onopen: (() => void) | null;
  onclose: (() => void) | null;
  onmessage: ((e: { data: string | ArrayBuffer }) => void) | null;
  send(data: string | ArrayBuffer): void;
  close(): void;
}

/** Joins the session's running game with the ticket the retro tab handed over: its answer. */
export const joinGame = <T>(io: Socket, game: TabGame, ticket: string): Promise<T> =>
  new Promise((resolve, reject) => {
    const go = () =>
      io.emit(`${game}:join`, { ticket }, (res: (T & { error?: string }) | undefined) =>
        res && !res.error ? resolve(res) : reject(new Error(res?.error ?? 'No answer')),
      );
    if (io.connected) go();
    else io.once('connect', go);
  });

/**
 * The game's socket over Socket.io, once joinGame() let us in: frames go both ways on
 * '<game>:frame'. Opens right after the game took it, keeps what arrives before the game listens,
 * closes when the connection drops.
 */
export const gameSocket = (io: Socket, game: TabGame): TabSocket => {
  let closed = false;
  const early: (string | ArrayBuffer)[] = [];
  const s: TabSocket = {
    binaryType: 'arraybuffer',
    onopen: null,
    onclose: null,
    onmessage: null,
    // Texts (the join, a ping) must arrive; a binary input is replaced by the next one, so it goes
    // volatile: dropped while the connection cannot take it, never piled up and replayed late.
    send: data => {
      if (closed) return;
      if (typeof data === 'string') io.emit(`${game}:frame`, data);
      else io.volatile.emit(`${game}:frame`, data);
    },
    close: () => {
      if (closed) return;
      shut();
      io.emit(`${game}:leave`);
    },
  };
  const onFrame = (raw: string | ArrayBuffer | ArrayBufferView) => {
    const data = ArrayBuffer.isView(raw)
      ? (raw.buffer.slice(raw.byteOffset, raw.byteOffset + raw.byteLength) as ArrayBuffer)
      : raw;
    if (s.onmessage) s.onmessage({ data });
    else early.push(data);
  };
  const onDrop = () => {
    if (closed) return;
    shut();
    s.onclose?.();
  };
  const shut = () => {
    closed = true;
    io.off(`${game}:frame`, onFrame);
    io.off('disconnect', onDrop);
  };
  io.on(`${game}:frame`, onFrame);
  io.on('disconnect', onDrop);
  // The game sets its handlers as it mounts: open on the next turn.
  setTimeout(() => {
    if (closed) return;
    s.onopen?.();
    early.splice(0).forEach(data => s.onmessage?.({ data }));
  }, 0);
  return s;
};
