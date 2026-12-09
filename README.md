# TAG BATTLE v20.12 server

Deploy all server files together to the existing Render service, including cpu_routes209.json. Build: pip install -r requirements.txt; start: python server.py. Keep DATABASE_URL unchanged. Protocol 19, exact client/server version 20.12. Verify https://tag-battle-server.onrender.com/ before deploying PWA. No manual DB migration or data reset. Startup automatically creates tb_match_snapshots211 and tb_replay_rights211, with indexes and one-time 30-day migration of older paid replay views. Existing recordings expire after 7 days if unpurchased or after the last active 30-day purchase expires; cleanup runs every 5 minutes. Keep existing database. Existing accounts, coins, skins, character growth, match history, replay and social data are retained. Crystal spawn cap is three; revival still costs ten. CPU uses precomputed physics-based routes and live validation with fallback for unsupported dynamic geometry.


20.12 adds authenticated batch leaderboard reads, earned profile badges and an additive claimed_items response for successful progression claims. No new tables or migrations.
