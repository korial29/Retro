# Ice Breaker Games

A new ice breaker game is accepted only if it meets the rules below. They are the ones the Air Hockey game was built to ([air-hockey](https://github.com/korial29/air-hockey)): a retro opens on any laptop or phone, often on a shaky connection, and a game must not make the app heavier for everyone.

Read this file before proposing or building a game.

## Size

| Rule | Limit | Air Hockey today |
| --- | --- | --- |
| Main bundle growth (registry entry, component, adapter) | ≤ 2 KB gzip | +1.8 KB when played in the retro, 1 KB less since it moved to its own tab |
| The game's own chunk, its dependencies included | ≤ 27 KB gzip (26 KB until air-hockey 3.3, 25 KB until 3.1) | 26.4 KB (air-hockey 3.3.1: the 3D view in WebGL2 written by hand, sound, tournaments, bots on the server, the precise pointer, the hit and goal feedback, and each scene its room round the table), plus its 1.4 KB page script |

- **Load the game on demand**: `import('…')` when the game starts (step `play`), never a static import of the game code. The lobby, the wheel and the other phases must not download it.
- **No new runtime dependency** other than the game itself, and no game engine or library (Phaser, Pixi, three.js, physics engines…). Air Hockey draws in 3D with WebGL2 written by hand, no library.
- **No assets**: no images, models, fonts, audio or video. Draw with Canvas 2D, SVG, CSS, emoji or WebGL by hand; synthesise sound with Web Audio (Air Hockey: a few oscillators and noise, muted on demand).
- No WebAssembly or Workers for game logic: an ice breaker is a few shapes.

Measure after `npm run build`:

```bash
for f in dist/assets/*.js; do echo "$f $(gzip -9 -c "$f" | wc -c)"; done
```

Compare with the same command on `main`: the main chunk may grow by 2 KB at most, the new chunk must stay under 27 KB.

## Full-page games

A game that cannot fit the rules above (a 3D game in WebGL, with its own sound) may still come in as a **full-page game**, Tiny FPS ([tiny-fps](https://github.com/korial29/tiny-fps)) being the first. It is played in a tab of its own, never inside the retro.

A game that fits the rules may be played in a tab too, when it needs the whole window to be read well: Air Hockey (`airhockey.html`) is, so that the table spans the full width. It keeps the size rules above.

| Rule | Limit | Tiny FPS today |
| --- | --- | --- |
| Main bundle growth (registry entry, lobby, map picker) | ≤ 2 KB gzip | +0.7 KB |
| The game's page | its own Vite entry (`fps.html`), no React | 1.2 KB + Socket.io client |
| The game's chunk | loaded by its page only, with `import()` | 318 KB gzip |

- **Its own page**: an entry of `build.rollupOptions.input` (`fps.html`, `airhockey.html`), its script in `src/<game>/main.ts`. The retro page must never reference the game's chunks.
- **Reuse the tab plumbing**: `OpenGameTab` in `src/components/icebreaker/shared.tsx` (ticket, button), `src/gameTab/` on the game page (`readTicket`, `joinGame`, `gameSocket`, `gameIo` for a Socket.io connection that opens in WebSocket, `joinGameWs` for a game's own WebSocket), `server/utils/gameTicket.js` on the server (`signGameTicket`, `verifyGameTicket`, typed per game).
- **Opened from a click**, with `window.open(…, '_blank', 'noopener')`, or the browser blocks the tab.
- **The game tab never joins the retro session** (`join-session`): its socket going would remove the player from the participants. The retro tab asks the server for a short-lived ticket (`<game>:ticket`), passed in the URL hash, and the game tab joins the game with it (`<game>:join`). The server re-checks the session's state at every join.
- **Sending a tab off**: when the session leaves the game (another game, the retro starts, the session closes) the server ends it and tells each tab why with `<game>:over` (`ended`); a user opening a second tab sends the first one off (`elsewhere`). The page then says so and points back to the retro.
- **Sound**: Opus at 12 kbps mono, loaded after the first click; switch the voices off when the game allows it (Tiny FPS: `voices: false`).
- Everything else below applies: Socket.io (or the game's own WebSocket, see Integration), names from the session, one game per session in this process, inputs capped, snapshots volatile.

## Performance

- **60 fps** on a laptop with 16 players. Paint what does not move once (offscreen canvas), animate only what does.
- **Never write the session per frame.** `mutateSession` is a database transaction: it only records steps (lobby, play, done). Live game state stays in memory on the server.
- **Real-time games**: the server is authoritative, at a fixed step. A client sends its input only, the server answers with snapshots.
  - Binary frames when they go out more than once a second, at most 60 Hz.
  - Snapshots go out with `socket.volatile.emit` (on a game's own WebSocket: dropped past 64 KB waiting, `MAX_BUFFERED`): the next one replaces a lost one. Inputs too, from the tab (`gameSocket` sends binary frames volatile): a lagging connection drops them instead of replaying them late.
  - Cap what a client may send (Air Hockey: 1 KB per frame) and drop the rest.
  - Turn-based games keep using the session state and the existing `icebreaker:*` events.
- **One game per session, in this process** (see `server/utils/airHockey.js`): stop it when its last player leaves. Several app instances would need sticky routing by session id.

## Integration

- Go through Retro's Socket.io connection and `authorizeActor`: no port of its own.
- **One exception, Air Hockey's own WebSocket** (the user's call: Socket.io sends a binary event as two messages, 120 a second per player at 60 snapshots): `server/utils/airHockeyWs.js` takes the upgrades on `/ws/airhockey` off the same HTTP server and port, with `ws`. The tab sends its ticket first, checked like `airhockey:join` (`admitAirHockey`); the server closes with 4000 and the reason to send it off, 4001 to refuse it, and pings every 5 s. The tab plays over Socket.io (`airhockey:join`, `airhockey:frame`) when that WebSocket never opens, so a reverse proxy that does not pass `/ws/` costs speed, not the game. Another game takes this road only with the same safeguards.
- The server sets the player names from the session, never from the client.
- Isolate the game's styles (Shadow DOM or scoped classes): nothing global.
- **Phones**: playable with a thumb (controls at least 44 px), text at least 12 px, and a hint when the game needs landscape.
- Register the game on both sides: `server/utils/iceBreaker.js` and `src/icebreaker/games.ts`.

## Tests

- Server: the game's host or state helpers (join, leave, payload caps, name from the session).
- Client: the lobby does not load the game; the game loads at `play` and is destroyed on leave. For a game in a tab: the retro tab never loads it, asks for the ticket and opens the page with it.
- Server, for a game in a tab: the ticket round trip (refused with another secret or another game's ticket), the on/off check, the tabs sent off (`ended`, `elsewhere`).
