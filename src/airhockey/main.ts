// The Air Hockey tab, opened from the retro's ice breaker (AirHockeyGame.tsx): the whole window for
// the table. No React, no app shell: the game's own WebSocket, the game loaded on demand, and a line
// of text when something goes wrong. Socket.io is loaded only if that WebSocket never opens.
import type { Socket } from 'socket.io-client';
import { gameSocket, joinGame, type TabSocket } from '../gameTab/gameSocket';
import { joinGameWs, Unreachable } from '../gameTab/gameWs';
import { readTicket } from '../gameTab/ticket';

/** The game's WebSocket path (server/utils/airHockeyWs.js). */
const WS_PATH = '/ws/airhockey';

const el = document.getElementById('game')!;
const msg = document.getElementById('msg')!;
const say = (text: string | null) => {
  msg.hidden = text === null;
  msg.textContent = text ?? '';
};

const ticket = readTicket('retro_airhockey_ticket');
let game: { destroy(): void } | undefined;
/** Sent off by the server: the game is over for this tab, no rejoining on reconnect. */
let off = false;
/** The WebSocket opened once: when it fails later, the server is away, not the path. */
let wsWorked = false;
/** Socket.io, once the WebSocket would not open at all. */
let viaIo: Promise<Socket> | undefined;
/** Reconnect attempts since the last success: the wait doubles, 10 s at most. */
let tries = 0;
let retry: ReturnType<typeof setTimeout> | undefined;

/** Why the server sent this tab off: the retro moved on, or the player joined from another tab. */
const OVER: Record<string, string> = {
  ended: 'The game is over. Go back to the retro.',
  elsewhere: 'You joined the game from another tab. You can close this one.',
};

const over = (reason?: string) => {
  off = true;
  clearTimeout(retry);
  game?.destroy();
  game = undefined;
  if (document.fullscreenElement) document.exitFullscreen().catch(() => {});
  say(OVER[reason ?? ''] ?? OVER.ended);
};

const lost = () => {
  if (off) return;
  say('Connection lost, reconnecting...');
  clearTimeout(retry);
  retry = setTimeout(() => void mount(), Math.min(10000, 500 * 2 ** tries++));
};

const startIo = async () => {
  const { gameIo } = await import('../gameTab/io');
  const io = gameIo();
  // The server drops a socket's player when it goes: back in on reconnect.
  io.on('disconnect', () => off || say('Connection lost, reconnecting...'));
  io.io.on('reconnect', () => void mount());
  io.on('airhockey:over', ({ reason }: { reason?: string } = {}) => over(reason));
  return io;
};

/** In with the ticket: the name the session gives us, and the game's socket to hand it. */
const join = async (): Promise<{ name: string; socket: () => TabSocket }> => {
  if (!viaIo) {
    try {
      const g = await joinGameWs<{ name: string }>(WS_PATH, ticket!, { over, lost });
      wsWorked = true;
      return { name: g.answer.name, socket: g.take };
    } catch (e) {
      if (!(e instanceof Unreachable) || wsWorked) throw e;
      viaIo = startIo();
    }
  }
  const io = await viaIo;
  const { name } = await joinGame<{ name: string }>(io, 'airhockey', ticket!);
  return { name, socket: () => gameSocket(io, 'airhockey') };
};

const mount = async () => {
  if (off) return;
  try {
    const [{ name, socket }, { airHockey }] = await Promise.all([join(), import('air-hockey')]);
    // Sent off while the game loaded.
    if (off) return;
    game?.destroy();
    game = airHockey(el, { name, socket: socket(), fill: true });
    tries = 0;
    say(null);
  } catch (e) {
    if (e instanceof Unreachable) return lost();
    say(
      (e as Error).message === 'No game running'
        ? 'The game is over or has not started. Go back to the retro.'
        : 'The game did not load. Go back to the retro and open it again.',
    );
  }
};

if (!ticket) {
  say('Open Air Hockey from your retro.');
} else {
  void mount();
}
