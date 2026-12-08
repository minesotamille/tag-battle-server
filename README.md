# TAG BATTLE v13.5

Python WebSocket server for 2–4 player rooms. Empty slots are filled by server-controlled CPUs; roles may include CPU Oni. The leader sets capacity, role, map, time and CPU difficulty. Only human players must ready up and vote for a rematch. No late joining during a match.

Deploy `server.py` to the existing Render service. Use the v13.5 PWA (WebSocket `/ws135`). Health: `TAG BATTLE v13.5 server ready`.

Each match uses a new separated spawn formation and varied CPU route choices.

Ghost visibility radius: 200px. Shield expiry emits a sound event; the existing shieldSlow timer drives the visual effect.
