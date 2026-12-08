# TAG BATTLE v18.2 server

Upload server.py, accounts.py, social.py, requirements.txt together to the existing GitHub repository. Keep the Render build command `pip install -r requirements.txt` and start command `python server.py`. Set DATABASE_URL only in Render Environment, using the direct Neon URL. No manual SQL is needed; the schema initializes automatically. Check Render logs for `Account database ready` and health `/` for `database ready`. Account route `/ws18account`, game `/ws14`, protocol 18. Update PWA to v18.2 after server is live.

Never commit credentials. Guest room battles are available without a DB; online matchmaking and shop require a valid account. Real Neon connection must be verified on deployment. See source README for migration limitations and recovery.

Social schema initializes automatically; do not drop existing tb_accounts or other tables. Existing sessions remain valid. Client and server versions must both be 18.2.
