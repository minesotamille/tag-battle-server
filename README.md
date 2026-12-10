# TAG BATTLE v20.18 server

Update with v20.18 PWA. Existing database schema and DATABASE_URL unchanged.

# TAG BATTLE v20.15 server

Deploy all server files together to the existing Render service, including cpu_routes209.json. Build: pip install -r requirements.txt; start: python server.py. Keep DATABASE_URL unchanged. Protocol 19, exact client/server version 20.15. Verify https://tag-battle-server.onrender.com/ before deploying PWA. No manual DB migration or data reset. Startup automatically creates tb_match_snapshots211 and tb_replay_rights211, with indexes and one-time 30-day migration of older paid replay views. Existing recordings expire after 7 days if unpurchased or after the last active 30-day purchase expires; cleanup runs every 5 minutes. Keep existing database. Existing accounts, coins, skins, character growth, match history, replay and social data are retained. Crystal spawn cap is three; revival still costs ten. CPU uses precomputed physics-based routes and live validation with fallback for unsupported dynamic geometry.


20.13 adds six role-specific catalog entries (White Eye, Shine Eye, Jewel for runner and oni), usable across all seven character colors. Server validation, purchases and equipped-skin persistence use existing storage and transaction paths. No new tables or migrations.

20.14: exclusive per-character cosmetic shop; role-shared entitlement, paired role-specific sprites, free common cosmetics in character selection. Existing ownership and balances retained. No manual schema migration. Prior equipped role-specific selections normalize to the runner non-default skin first, otherwise the oni non-default skin.

20.15: client palette and purchase confirmation; optional expected level validation for upgrades. No database migration.

v20.20: optional diagnostic data in existing ping/pong when `diag: true`; tick timings are global rolling samples, queue and skipped counts are per connection/round. No database migration required. Update the client and server together.

v20.21: optimized online bot prediction, per-tick shared 2 ms soft budget, cached geometry and phase graphs, and startup-only gc.freeze() before accepting clients. Keep the normal cyclic GC enabled for subsequent objects. Deploy with `python server.py` (existing Render start command). Extended optional ping diagnostics. Exact client/server version 20.21, protocol 19, no schema changes. Update both client and server.
