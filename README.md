# TAG BATTLE v9.2 対戦サーバー

既存の Render Web Service（tag-battle-server）をそのまま利用できます。

1. GitHub の既存リポジトリ `minesotamille/tag-battle-server` の `server.py` をこのバージョンに上書きし、コミットしてください。その他の設定ファイルは従来と同じです。ZIPそのものはアップロード不要です。
2. Render の自動デプロイを確認します。自動デプロイが無効なら Manual Deploy → Deploy latest commit を選択します。
3. Render の公開URLを開くと `TAG BATTLE v9.2 server ready` と表示されます。
4. Netlifyの既存プロジェクトにゲーム本体 v9.2 を展開してアップロードします。
5. 両端末で v9.2 を開き、オンライン対戦をテストします。

WebSocket: `wss://tag-battle-server.onrender.com/ws92`
Python: `.python-version` を参照。Build: `pip install -r requirements.txt`。Start: `python server.py`。

v9.1 と v9.2 のオンライン通信は互換性がありません。更新中は一時的にオンライン対戦できなくなることがあります。CPU戦は従来どおりです。

ロビー: リーダーが役割と時間を設定、参加者が準備完了、リーダーが開始。設定変更で準備状態を解除。対戦終了後は両者の再戦希望で同じ役割のまま再戦、片方のルーム復帰で両者ロビーへ。退出した場合は残ったプレイヤーがロビーに戻り、必要ならリーダー権限を引き継ぎます。オンラインは移動・ジャンプのみ。サーバーは60Hz演算・20Hz状態送信です。
