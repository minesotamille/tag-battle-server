# TAG BATTLE v15.0

## 更新手順
1. GitHubの `server.py` をサーバーZIPのものに差し替える（Renderが自動デプロイ）。
2. Cloudflare Workersの静的ファイルをPWA ZIPで更新する。
3. ゲームを再読み込みする。WebSocket接続先 `/ws14`、protocol 14、version 14.1。

## 能力調整
`server.py` 冒頭の `BALANCE` が主要能力パラメーターの正本。オンライン接続時にサーバーから受信し、クライアントの表示・予測・能力説明にも反映する。オンラインの数値変更のみならサーバーの再デプロイで反映される。CPU戦・プラクティス（オフライン）は同梱の既定値を使うので、ソースキットの `python build.py` でPWAを再生成して更新する。ルール構造や通信仕様の変更は両方更新が必要。ゲームのロジックは従来のv13.7を維持。

## 通信復帰
意図しない切断時は対戦を中断してロビーへ戻り、60秒間同じ座席・能力・ルーム設定を保持する。再接続待ちの間は対戦開始不可。トークンを使って同じタブで自動復帰・再読み込み復帰できる。期限切れやサーバー再起動時は再入室が必要。意図的な退出では座席を解放する。試合途中から再開する機能ではない。

## 結果・ポイント（v15.0）
逃げは生存時間1pt/秒、逃げ切り200pt、実移動100内部単位ごとに1pt、鬼の中心から300内部単位以内にいた時間3pt/秒。鬼は捕獲1人戦300pt、2人戦160pt/人、3人戦120pt/人、全員捕獲した場合のみ残り時間3pt/秒、実移動100内部単位ごとに1pt。完成した秒・距離単位ごとに加算し、端数切り捨て。無限時間のCPU戦では残り時間ボーナスなし。節約ボーナス・全員捕獲固定ボーナスなし。瞬間移動は距離に含めず、捕獲後は加算しない。CPUも順位とポイントの比較対象。順位は逃げ側の生存時間順で、同着は同順位。プラクティスと中断試合は無報酬。オンラインではサーバーで集計し、最終結果のみ送信する。内部の距離単位は能力説明・リザルトには出さない。
既存の端末内戦績キーを維持し、CPU戦・ルーム戦別に `totalPoints`（累計）、`balance`（残高）、`history`（直近100試合）を追加。試合結果の再描画で二重加算しない。ポイントは端末内の暫定記録で、アカウント・ショップ・サーバー永続化は未実装。公開時は両方をv15.0に更新すること。

## 開発用
ソースキット内 `client/src` は元の実行順に分割したJavaScript、`client/style.css` はCSS、`client/template.html` はHTML構造。`client/order.json` が結合順序。`python build.py` で従来どおり単一HTMLのPWAと単一Pythonサーバーを `dist/` に生成する。描画画像とCPU経路データは大きなデータファイルとして隔離。サーバーは既存Renderの起動方法を維持するため単一ファイルのまま、機能別の見出しを追加。

## v15.0
- 名前入力（最大16文字、端末保存）・累計ポイント表示。オンラインでは名前を座席に紐付け、再接続でも維持。
- リザルトに役割別の画像と控えめなアニメーションを追加。逃げは提供された3枚の画像を使用。
- ジャンプ・待機の描画のみ変形。物理・能力・ポイント式は変更なし。

## v15.0 通信
可視キャラクターの移動方向を同期し、接近時の描画予測に使用。捕獲条件は変更せず、捕獲イベント発生時は即時送信。


## v15.0 original skin shop
- Eight original supplied images embedded without re-encoding. Existing 18 ability icons and physics remain unchanged.
- Existing solo/online point balances are coin earnings (1:1); purchases use a separate persistent local ledger. Lifetime points are not reduced.
- Role-specific skin selection is sent on create/join; server validates IDs, preserves them during reconnect and includes them in results. CPU and status-effect art remain unchanged.
- Exact version/protocol handshake: 15.0 / 15. Existing /ws14 endpoint retained.
- Local storage only; no account, secure currency, or cross-device sync.
