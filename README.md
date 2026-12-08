# TAG BATTLE v13.7

Python WebSocket server for 2–4 player rooms. Empty slots are filled by server-controlled CPUs; roles may include CPU Oni. The leader sets capacity, role, map, time and CPU difficulty. Only human players must ready up and vote for a rematch. No late joining during a match.

Deploy `server.py` to the existing Render service. Use the v13.7 PWA (WebSocket `/ws137`). Health: `TAG BATTLE v13.7 server ready`.

Each match uses a new separated spawn formation and varied CPU route choices.

Ghost visibility radius: 100px. Shield lasts 4s, expiry slows for 1s and emits a sound event; the existing shieldSlow timer drives the visual effect.

Mine detonation radius: 75px. Mine slow reduces horizontal speed to 25% for 2s; jumping remains enabled. Mine hits cancel dashes without adding stun.
Mine contact starts a fresh 5-second placement cooldown for Oni; remaining mines are preserved.
Contact-triggered mines use the same 75px area damage and visual effect as manual detonation; other mines remain armed.

Balance: Dash Through 400px / 7s CT; Impact 15s CT; Speed 1.25x for 3s; Shrink gravity 75%; Oni passes blockades; Recall reactivation within 5s, then 5s cooldown after return or expiry.
