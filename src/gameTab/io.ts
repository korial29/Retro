import { io } from 'socket.io-client';

/**
 * The Socket.io connection of a game tab: WebSocket first, for frames at 60 Hz from the start (the
 * app's socket opens in long-polling, where snapshots are dropped until the upgrade), long-polling
 * only if the WebSocket cannot open.
 */
export const gameIo = () =>
  io(undefined, { path: '/socket.io', transports: ['websocket', 'polling'], tryAllTransports: true });
