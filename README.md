# TAG BATTLE v16.0 server

Python WebSocket server. Deploy server.py using existing requirements and Render settings. Protocol 16, endpoint /ws14 retained; both clients and server must use 16.0.

Public matching is server controlled (`match`, `match_status`), and cannot be joined by room code or configured by clients. Random roles and map, 30s queue, four total players, 15s selection, 60s round. Rewards are computed on server and sent only for completed public matches, with unique reward IDs. Private rooms continue to calculate points without rewards. Wallet persistence is client-side; not secure against tampering.
