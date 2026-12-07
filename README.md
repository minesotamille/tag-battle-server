# TAG BATTLE v9 対戦サーバー

v9オンラインβ用。CPU対戦は従来通りNetlify上で動作します。

## Renderで公開
1. GitHubで新しいリポジトリ（例：tag-battle-server）を作成し、このフォルダの中のファイルをアップロード（ZIPのままではなく解凍）。
2. https://dashboard.render.com/ で New → Web Service。作成したリポジトリを選ぶ。
3. Runtime: Python / Instance Type: Free / Build Command: `pip install -r requirements.txt` / Start Command: `python server.py`。Health Check Path は `/`（設定可能な場合）。Root Directory は空欄（ルートにファイルを置いた場合）。
4. Deployし、発行された `https://...onrender.com` をブラウザで開く。`TAG BATTLE v9 server ready` が表示されたら稼働中。
5. Netlifyにv9のPWA（別ZIP）をアップロード。オンライン対戦の「対戦サーバーURL」に上記HTTPS URLを入力し、ルーム作成。招待リンクまたはURLと6桁のコードを相手に共有する。

## PCでのローカルテスト（任意）
```
python -m pip install -r requirements.txt
python server.py
```
別のターミナルでPWAフォルダに移動して `python -m http.server 8000`。ブラウザで `http://localhost:8000` を2つ開き、対戦サーバーURLに `http://localhost:8765` を入力（HTTPS公開ページからHTTPサーバーには接続できません）。

## v9の制約
- 1対1、移動・ジャンプ・捕獲・制限時間のみ。スキルとウルトはオンラインでは無効。CPU戦は従来仕様。
- 同期はサーバーが60回/秒で計算し、20回/秒で状態を配信。高度なラグ補正・再接続・再戦は未実装。
- アカウント不要。ルームはメモリ内のみで、再起動時に消える。招待コードを知っている人なら参加できるため、知らない人へ公開しないこと。
- Render無料枠はアイドル時に休止し、初回接続時の起動に時間がかかることがあります。
