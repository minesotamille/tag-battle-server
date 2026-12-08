# TAG BATTLE v13.6.2

Python WebSocket server for 2–4 player rooms. Empty slots are filled by server-controlled CPUs; roles may include CPU Oni. The leader sets capacity, role, map, time and CPU difficulty. Only human players must ready up and vote for a rematch. No late joining during a match.

Deploy `server.py` to the existing Render service. Use the v13.6.2 PWA (WebSocket `/ws1362`). Health: `TAG BATTLE v13.6.2 server ready`.

Each match uses a new separated spawn formation and varied CPU route choices.

Ghost visibility radius: 200px. Shield expiry emits a sound event; the existing shieldSlow timer drives the visual effect.

Mine detonation radius: 100px. Mine slow reduces horizontal speed to 25% for 2s; jumping remains enabled. Mine hits cancel dashes without adding stun.
Mine contact starts a fresh 5-second placement cooldown for Oni; remaining mines are preserved.
Contact-triggered mines use the same 100px area damage and visual effect as manual detonation; other mines remain armed.
