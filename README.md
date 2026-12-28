# naxus-dbms

Naxus 製 DBMS の開発用リポジトリです。[多段索引と大量取込](#多段索引と大量取込)では、昇順取込に続いて[任意位置の挿入・更新・削除](#任意位置の挿入更新削除)を 1,000 万件まで PostgreSQL と比較します。M29.4 で、同じ保存先を開く複数のプロセスから、読み取り中の世代の維持、複数の書き手の競合、1 行の条件付き更新を検証しました。M29.3 の確定と復旧、M29.2 の主キー索引と部分更新、M29.1 の全件保存も使えます。M29.6 で記事表のローカルサーバーを試作しました。

工程と完了条件は [Naxus 開発計画の M29 DBMS 節](../naxus-docs/ROADMAP.md#m29-dbms) で管理します。リンクは `naxus-docs` と `naxus-dbms` を隣に置いたローカル環境向けです。

サーバー SQL の改善中は、同じ操作の改善を3件まとめるごとに、対象の機能試験と [操作別の簡易測定](benchmarks/README.md#対象操作の簡易測定) で効果を確認します。集約の例は `mise run benchmark -- .work/簡易 --quick aggregate --previous .work/変更前` です。工程の最終確認時に、全件試験と [組み込み KV・組み込み SQL・サーバー SQL の一括測定](benchmarks/README.md#工程ごとの一括測定)を実行します。`mise run benchmark -- .work/今回 --previous .work/前回` で新しい試験 DB と出力先を用意し、操作単位で PostgreSQL と前回の値を比較します。

## 機能回帰試験

DBMS 直下で `mise run test` を実行すると、[全件の実行計画](tests/run_all.py)に沿って、記事取引、ストレージ、サーバー SQL、組み込み KV・SQL、旧版との互換性、Ubuntu での復元、ベンチマークの単体試験を直列で検査します。性能測定は上記の `mise run benchmark` で実行します。

- macOS arm64 の専用 worktree で `.work/layout312/bin/python`、`.work/sdk`、Xcode コマンドラインツール、json-c、PostgreSQL、QEMU を用意します。[中間版2本](../naxus-docs/development/dbms/sql.md#全回帰の再現手順)と[停止中の試験用 Ubuntu](tools/build/ubuntu-vm.sh) も必要です。履歴にある旧版は自動でビルドします。
- 出力先は毎回新しい `.work/regression-*/` です。各実行のログを保存します。必要な資材の不足、試験の登録漏れ、途中の失敗は非ゼロ終了です。失敗した試験は自動再実行しません。[検査範囲と再現方法](../naxus-docs/development/dbms/sql-regression.md)
- 個別に実行するときは `mise run test-articles`（従来の7本）、`test-sql`、`test-embedded`、`test-embedded-sql`、`test-benchmark` を使えます。

## M29.10.2.5　組み込み SQL をメモリ・一時・永続方式で使う

[独立アプリ](examples/embedded-sql/main.nx)は [SqlDatabase](src/embedded-sql/sql-database.nx) を受け取り、同一プロセスで表の作成と3行の追加を一括確定し、読取権限に切り替えて検索します。DB サーバーや IDE は不要です。macOS arm64、固定 SDK、Xcode コマンドラインツールと json-c を使います。JSON_C_PREFIX の既定値は /opt/homebrew/opt/json-c です。

```sh
python3 -B -m tools.build.embedded_sql .work/sdk examples/embedded-sql .work/sql-app
.work/sql-app
python3 -B -m tests.embedded_sql.check_memory .work/sdk
```

- `openMemory()` は管理権限で空の DB を開き、ID を返します。0 の場合は直後に `openError()` で原因を確認します。1プロセスで同時に開ける組み込み SQL は1個です。取引の外で `restrictAccess(id, 2)` は書込まで、`restrictAccess(id, 1)` は読取までに制限します。権限を戻すことはできません。
- `execute(id, sql)` で v5 の SQL を1文ずつ実行します。BEGIN から COMMIT までは同じ ID を使用し、文の失敗後は ROLLBACK します。取引の外では自動確定です。表や索引の確認には `tables`、`indexes`、`describe`、検索計画には EXPLAIN SELECT を使います。
- `executeBound(id, sql, params)` は `$1` から順に [SqlParameter](src/embedded-sql/sql-parameter.nx) のリストを対応付けます。値は `integer(n)` または `nullInteger()` で作ります。表名や列名には使用できません。
- 戻り値の `code` が0なら成功です。`json` に v5 の列・行・確定状態やエラー情報が入ります。例では在庫数が NULL と 0 の2行を取得し、`close(id)` 後に結果を表示します。このメモリ DB は再度開くと空です。

[保存方式を選べる独立アプリ](examples/embedded-sql-store/main.nx)の第1引数には、永続 DB のルート、`:temporary:`、`:memory:` のいずれかを指定します。以降は1引数につき SQL 1文です。次の例では、プロセスを終了してから同じ DB を読みます。

```sh
python3 -B -m tools.build.embedded_sql .work/sdk examples/embedded-sql-store .work/sql-store
base=$(mktemp -d .work/store.XXXXXX)
.work/sql-store "$base/db" "BEGIN" "CREATE TABLE stock(k INTEGER PRIMARY KEY, qty INTEGER)" "INSERT INTO stock VALUES(1,7)" "COMMIT"
.work/sql-store "$base/db" "SELECT * FROM stock"
```

- `openTemporary()` はデータを書き込む前に一時ファイルの名前を削除し、close やプロセス終了で内容を破棄します。`openMemory()` は DB ファイルを作成しません。
- `openPersistent(path)` は未作成のパスに NXSQL002 を作成するか、既存の NXSQL002 を開きます。所有者専用で拡張属性を使える保存先が必要です。`openPersistentAs(path, access)` で読取・書込・管理を選べます。新規作成は管理のみです。
- 先に所有した側が閉じるまで他方は BUSY（8）です。正常終了後はどちらからでも切り替えられます。異常停止後に未反映の WAL が残った場合は、書き込んだ方式で再起動し、正常に閉じてから切り替えてください。サーバー版の `-d` と同じルートを指定します。形式変換や書き出しは不要です。結果不明（9）は再送せず、閉じて復旧後に世代とデータを照合します。

### 元 DB を変更せずに SQL を試す

[隔離実行の例](examples/embedded-sql-preview/main.nx)では、在庫を7から10に変更して検索した後、元の在庫が7であることを同じ ID で確認します。

```sh
python3 -B -m tools.build.embedded_sql .work/sdk examples/embedded-sql-preview .work/sql-preview
.work/sql-preview
python3 -B -m tests.embedded_sql.check_preview .work/sdk
```

- 明示取引の外で `preview(id, steps)` に1文ずつ格納した `List<string>` を渡します。3方式とも同じ世代を固定し、変更分だけを重ねます。全件複製、隔離用 DB の作成、元への確定は行いません。BEGIN・COMMIT・ROLLBACK は拒否します。
- `previewBound(id, steps, params)` の番号は全ステップで共通です。`previewFor(id, steps, params, milliseconds)` では1〜300,000ミリ秒の期限を指定できます。別スレッドから `activePreview(id)` で対象の実行番号を取得し、`cancelPreview(id, ticket)` で取り消せます。
- 成功時は文ごとの結果、差分の件数、定義・行の変更例を返します。成功・失敗・取消とも開始した隔離処理の変更を全て破棄します。1〜64文、変更は最大64内部操作かつ128 KiB、応答全体は65,536バイトまでです。

`mise run test-embedded-sql` で3方式の通常操作と隔離実行、同一保存先の双方向切替、排他と同じ方式での停止後の復旧を検証します。[再現手順と検証範囲](../naxus-docs/development/dbms/embedded-sql.md)

[独立アプリの性能測定](benchmarks/README.md#m291025組み込み-sql-の操作別性能)では、3方式の17操作を測りました。正式採用には操作別に PostgreSQL 同等以上が必要です。永続方式と PostgreSQL 19.0 を比較した16操作は256行・4,096行とも速度条件に未達で、正式採用は保留です。隔離実行は差分を返すため参考値です。[操作別の結果と未達項目](../naxus-docs/development/dbms/embedded-sql-performance.md)

永続方式の自動確定 SELECT は毎回先頭のメタ情報を読み、同じ世代で保存先の検査に成功した場合に限り、[取得済みの表定義など](src/embedded-sql/catalog-pages.h)を最大8ページ、要求を含めて16 KiB まで再利用します。[主キー検索の検証と3方式の現行比較](../naxus-docs/development/dbms/sql-catalog-unpin.md)

[サーバー SQL・組み込み SQL・組み込み KV の初回比較](../naxus-docs/development/dbms/server-sql-performance.md)では、公開版と作業版の違い、同じ接続で読取世代を固定したときの応答時間を確認できます。[測定手順](benchmarks/README.md#組み込み-kv組み込み-sqlサーバー-sql-の比較)

## M29.10.1.13　組み込み KV

[独立アプリ](examples/embedded/main.nx)は同一プロセス内で [Database](src/embedded/database.nx) を使います。macOS arm64 で固定 SDK を .work/sdk に置き、次のようにビルドします。SQL、記事の例、サーバー、IDE は使いません。

```sh
python3 -B -m tools.build.embedded .work/sdk examples/embedded .work/demo
dir=$(mktemp -d .work/embedded.XXXXXX)
(cd "$dir" && ../demo && ../demo)
```

初回に example.kv を作成して登録します。2回目は再オープンして読みます。どちらも 10、0、42 を各行に表示します。試験は `mise run test-embedded` です。既存形式との照合用に kv-bulk もビルドします。

保存方式はアプリが選びます。いずれも失敗時は 0 を返し、直後に openError() を確認します。開いた DB は close(id) で解放します。

- openMemory() は RAM にページを保持します。DB ファイルを作りません。
- openTemporary() は TMPDIR（未指定・空なら /tmp）に一時ファイルを作り、書き込む前に名前を削除します。ディスク利用を許可する場合に選びます。失敗時の自動切替はありません。
- openPersistent(path) は終了後も内容を保持します。一時・メモリの各 DB は呼び出しごとに独立し、開き直すと空です。[3方式の独立アプリ試験](tests/embedded_modes/main.nx)

永続保存先は未作成のパスか、この API が作った専用ディレクトリに限ります。get は成功時に空の List<int> にバイト値を追加します。不在は 11、空値は成功で長さ 0 です。永続 DB の登録・更新・削除の結果 8 は結果不明です。自動再送せず close 後に開き直して確認します。[検証結果と制約](../naxus-docs/development/dbms/embedded.md)

update は既存キーの値を置換し、delete はキーを削除します。どちらも対象がなければ 11 です。range は両端を含むバイト列の昇順で検索します。空の List&lt;KvRow&gt; と List&lt;int&gt; を渡すと、各行のキーと値の開始位置・長さ、および連結したバイト値が入ります。該当なしは成功で0件、上下限の逆転は 2、内部 COPY 形式で 1 MiB を超える結果は 6 です。エラー時に途中の行を返しません。[5操作の利用例と試験](tests/embedded/main.nx)

### DB を開いている間の再利用

起動時に開いた DB の ID を操作間で再利用し、不要になった時点で close(id) を呼びます。新しいサーバーやワーカースレッドの起動はありません。永続方式は open 時に WAL を準備・復旧し、ディレクトリ、ノード、WAL 2本の計4本の FD と確定済みの管理情報を保持します。2世代形式の管理ファイルを更新するときに FD をもう1本開き、次の公開で再利用します。読取用の索引キャッシュは DB 単位です。永続ファイルの属性が変わると保持状態を破棄して再検査します。直接ファイルを書き換える運用はサポートしません。一時・メモリ方式も管理情報と作業領域を再利用します。

組み込み版では、同期的な失敗から各 C 呼び出し内で戻るために sigsetjmp と siglongjmp を使います。DBMS は呼び出し元のシグナルマスクを変更せず、毎回の保存も省きます。[アプリ側のシグナル状態を検査する試験](tests/embedded_mask/main.nx)を test-embedded に含めています。

### 範囲検索の値の読み込み

永続・一時保存では、上下限が異なる範囲検索で、近くにある小さな値を 4 KiB ごとにまとめて読みます。[値のキャッシュ](src/embedded/value-cache.h)は DB ごとに必要になった時点で確保し、ページ本体は永続で最大 64 KiB、一時で最大 32 KiB です。メモリ方式は既存のブロックから直接読みます。

単一取得では既存ページだけを再利用します。未確定の変更を含む取引はこのキャッシュを使いません。新しい確定内容の反映、保存先の変化、範囲の読取失敗で古い値を破棄します。CRC と範囲結果全体を確認してから返します。[可視性と障害時の試験](tests/embedded/check_values.py)・[3方式と配置別の測定](benchmarks/README.md#キャッシュ容量を超える範囲検索)

### 永続 DB の確定と書き戻し

変更のある取引ごとに WAL を同期し、変更ページが同じ DB から見える状態で成功を返します。後続の書き込みで[チェックポイント](src/embedded/checkpoint.h)を分割実行します。通常の close は未確定の取引を取り消し、残った確定分を書き戻してからロックを解放します。close が 7 の場合も ID は失効します。結果不明の DB は書き戻さずに閉じ、再オープン時に復旧します。確定済みの操作を再送しないでください。

1世代内の WAL は先頭の NWR5 に続けて組み込み専用の NXK6 を記録します。永続 DB で初めて複数取引をまとめて書き戻すと、tree.nxb は [NXK1 の2世代形式](src/engine/transaction/kv-head.h)に移行します。次からは検証済みの最新領域と反対側を更新し、容量を拡張する場合にファイルを置換します。公開前にパスと FD を照合し、公開後も保存先を再確認します。拡張で置き換えた古い FD は解放します。

**移行した DB は正常終了後も旧版では開けません。** 旧形式の NXH2・NXH3 はこの版で開けます。異常終了後はこの版の openPersistent で復旧し、正常に close してからこの版の kv-bulk tx-view で検査してください。2世代はバックアップ用ではありません。WAL や管理ファイルを手作業で削除しないでください。[複数取引の停止・復旧試験](tests/embedded/check_checkpoint.py)

### 独立アプリで測定する

kv-bulk のビルド後、`python3 -B -m benchmarks.workloads.embedded .work/sdk .work/kv-report` で3方式の5操作と4変更の一括取引を測定します。出力先は毎回新しいパスを使います。任意の `--postgres` は専用の対照試験を追加します。小規模な16巡では、永続の更新・削除の p99 が前版比で約21%、約35%短縮しました。5操作と4操作一括の p50・p99 の集計値はいずれも PostgreSQL を下回りました。巡ごとの逆転と最大値のばらつきがあり、正式採用は保留中です。[測定条件と実行手順](benchmarks/README.md)・[結果と制約](../naxus-docs/development/dbms/embedded.md)

### 強制終了後に開き直す

永続 DB は同じパスを openPersistent で開きます。ロックを取得して、識別できる初期化中の領域を復旧し、既存の WAL を再生します。応答が途絶えた変更は再送せず、再オープン後に値を確認してください。使用中なら 9、所有元や形式を確認できない場合は 2 または 7 です。自動でディレクトリを消去しません。

一時 DB は次の openTemporary で同じ TMPDIR 内の使用済みの空ファイルを確認し、所有情報が一致してロックを取得できるものだけを回収します。一時・メモリとも前回の内容は復元しません。永続・一時の作成には macOS の拡張属性が使える保存先が必要です。作成から所有情報の記録までに停止した場合は未識別の空ファイルやディレクトリが残る可能性があります。[停止試験](tests/embedded/check_recovery.py)

### 複数の変更を一度に確定する

[独立アプリの例](examples/embedded-transaction/main.nx)では2つのキーを一緒に初期化します。`begin(db)` は新しい取引 ID を返します。0 の場合は `beginError()` を確認します。取引 ID を5操作に渡すと先行する変更も見え、DB ID からの読み取りは確定済みの内容だけを返します。保存先ごとに1取引、最大64変更です。

取引ごとに[変更ページと割り当て状態](src/embedded/preview.h)を保持し、次の操作には追加した変更だけを適用します。元の DB の確定済みページとキャッシュを保護します。永続 DB の世代切替や再読込で配置が変わった場合は、WAL 受付前に取引の入力から組み直します。[適用回数・取消・復旧の試験](tests/embedded/check_preview.py)

`commit(tx)` は全変更を一括確定し、`rollback(tx)` は全変更を捨てます。永続 DB では1取引を1つの WAL レコードにまとめます。取引中の操作失敗後は取消が必要です。get の不在は正常な検索結果です。確定結果 8 の場合は取引 ID が失効し、元の DB を閉じて再オープンするまで再利用できません。自動再送は行いません。[取引の検証と制約](../naxus-docs/development/dbms/embedded.md)

## M29.9.7 SQL の権限・中断・復旧・互換性

`mise run test-sql` で通常実行と隔離実行の権限、取引失敗、応答喪失、再起動を検査します。障害注入には専用の一時ビルドと DB を使います。旧版の実行ファイルを使う双方向接続と形式移行を含む[全回帰の再現手順](../naxus-docs/development/dbms/sql.md#m2997-権限中断復旧互換性)は別途記載しています。

確定し得る要求の送信後に応答が失われた場合は `OUTCOME_UNKNOWN` です。自動再送せず、新しい接続で世代・定義・行を照合します。隔離実行での結果不明は隔離側の確定に限ります。

## M29.9.6.4 隔離領域の容量・実行期限・回収

隔離実行の既定上限は一時ファイルの合計64 MiB、実行時間5分です。WAL と公開情報の置換中の一時ファイルも含みます。次の例では上限を8 MiB、10秒に下げます。

```sh
out/release/naxus-dbms -d "$dir" --sandbox --diff -f migration.sql \
  --max-bytes 8388608 --timeout-ms 10000 --json < "$key"
```

切断や期限切れで隔離処理を中止します。異常終了で残った領域は起動時と次回の隔離実行時に所有と使用状況を確かめて回収します。指定した上限に未対応の旧サーバーには本文を送りません。[上限の対象、失敗時の扱い、回収条件](../naxus-docs/development/dbms/sql.md#m29964-容量と実行時間の上限隔離領域の回収)

## M29.9.6.3 列別の変更と検索結果・実行計画の比較

`--sandbox --diff` は変更された列の旧値・新値、変更の種類と文番号を表示します。`--compare` を繰り返すと各 SELECT の結果と計画をファイルの実行前後で比較できます。[使用例と制限](../naxus-docs/development/dbms/sql.md#m29963-列別の変更と検索結果実行計画の比較)

```sh
out/release/naxus-dbms -d "$dir" --sandbox --diff -f migration.sql \
  --compare 'SELECT qty FROM bins' \
  --compare 'SELECT id FROM bins WHERE qty=7' --json < "$key"
```

比較用の表は利用者が作成します。新規 DB は空です。列や表が片側だけにある場合は比較不能の理由を返します。結果の順序は問わず、同じ行の出現回数と NULL を含めて比較します。

## M29.9.6.2 SQL ファイルの隔離実行

起動中の NXSQL002 で `out/release/naxus-dbms -d <dir> --sandbox --diff -f migration.sql --json < admin.key` を実行できます。`--sandbox` を省いた通常の `-f` は接続先の DB に適用します。`--diff` だけの指定や未対応サーバーへの隔離要求は拒否します。

`preview` は開始世代を保持し、既存の木を共有して、変更を専用の追記ファイルと WAL に記録します。CLI は SQL の内容を送り、各文は通常と同じ権限で実行されます。成功時は文ごとの結果と隔離側の確定回数を返します。`--diff` は行・定義・索引等のキーの純増減と更新件数を加えます。失敗時はそこで停止し、隔離内容は破棄します。昇格・自動適用は行いません。[起動手順、API v6、上限と検証](../naxus-docs/development/dbms/sql.md#m29962-隔離実行の-api-と-cli)

## M29.9.5 SQL の結合、集約、副問い合わせと実行計画

[SQL の起動例、API v5 と復旧試験](../naxus-docs/development/dbms/sql.md)・[設計判断](../naxus-docs/adr/dbms/0029-sql.md)

サーバーSQLの v5 では、書込権限がある接続が行や表・索引を変更するとき、[保存処理の子プロセス](src/sql/storage/bridge.h)が読取と確定を担当し、次の変更でも条件を満たせば同じ子を使います。BEGIN で固定した世代は取引終了まで保ちます。確定直前に競合を確認し、取引ごとに WAL を同期します。確定結果が不明な要求は再送しません。隔離実行には待機中の子を引き継ぎません。[試験と測定記録](../naxus-docs/development/dbms/sql-current-steps.md)

同じ子で自動確定の INSERT・UPDATE・DELETE が続く場合と、行と索引のデータだけを変更する明示取引が続く場合は、それぞれ[本体への書き戻し](src/engine/transaction/sql-batch.h)を最大128取引分まとめます。各取引で WAL を同期し、[確定済みの変更ページ](src/engine/snapshot/sql-latest.h)を別接続の自動確定 SELECT に公開します。先頭の取引、定義変更、自動確定と明示取引の切替時は個別に書き戻します。変更が1 MiB・256区間のいずれかを超えた場合や共有できない場合も直ちに書き戻します。連続更新の終了時、待機時、正常切断時には残りを反映します。明示取引の途中で待機した場合は、先に確定した分だけが対象です。

正常終了後に共通の NXSQL002 を開けます。通常の永続 SQL の WAL はサーバーSQLが NWS6、組み込みSQLが NWE6 です。未反映の変更は書き込んだ方式で復旧します。旧版では新しい WAL を扱えません。[公開前の読取、停止後の復旧と切替の試験](tests/embedded_sql/pipeline.py)

この子が確定する場合は、公開用の排他下で保存先を照合します。WAL 同期後に[空の管理ファイルの作成](src/engine/transaction/sql-head.h)と本体の書き戻しを並行し、置換後は新しいファイルの記述子を保持します。取引ごとの WAL 同期と確定世代の公開を済ませ、世代の固定を解除してから、確定世代と解除の完了をまとめて通知します。前回の変更が行・索引データだけなら、同じ子が最新世代を再検査して固定した後の BEGIN と INSERT・UPDATE・DELETE で取得済みの定義を使えます。表や索引の定義を変えたときや、別の接続が更新したときは取り直します。[保存先の差し替え・停止復旧・定義変更の試験](tests/server/check_sql_views.py)

同じ接続で自動確定の SELECT を続けるとき、[読取用の子プロセス](src/sql/storage/idle-view.h)を最大1個再利用します。文末に読取ロックを解放し、次の文では子が保持するファイル記述子を使って管理ファイル、ノード、WAL を再検査します。変化があれば行を読む前に通常の世代選択・復旧に戻ります。別接続の確定は次の文に反映されます。明示取引では従来どおり BEGIN 時の世代を保持します。[試験](tests/server/check_sql_views.py)・[子の再利用](../naxus-docs/development/dbms/sql-read-worker.md)・[保存先の検査と測定結果](../naxus-docs/development/dbms/sql-storage-checks.md)

同じ子が同じ世代を参照できる場合は、[カタログの取得結果](src/sql/storage/catalog-replies.h)を接続側で再利用します。保持するのは管理情報、索引・制約、表名、列定義の完全な応答だけです。合計16 KiB・8件を上限にし、収まらない分は通常どおり取得します。子を回収すると保持内容も無効になります。文ごとに権限と列名を検査し、実行計画を作成します。[診断と測定結果](../naxus-docs/development/dbms/sql-catalog-read.md)

サーバー v5 の自動確定 SELECT で子を再利用するときは、[世代確認と最初の範囲取得](../naxus-docs/development/dbms/sql-view-range.md)を1往復にまとめます。保存済みの定義から取得範囲を仮に決め、子が公開時と同じ排他の下で世代を確認し、共有ロックを取得してから読みます。取得不要の場合も応答前に世代を確認します。子が読取前に再利用を明示的に拒否した場合だけ、[同じ文を新しい世代で解析し直します](src/sql/main.nx)。通信異常や結果不明時には再送しません。

[待機中の読取専用の子](src/sql/storage/idle-view.h)は、世代確認だけの1バイトと、最初の範囲を含む最大548バイトの内部要求を区別します。最初の読取りで受信できなかった分だけを追加で読み、要求がそろってから世代を確認します。書込用の子と公開プロトコルは従来どおりです。

[SQL の式の解析](src/sql/select/parse-select.nx)では、識別子の次が開き括弧のときに関数名や EXISTS を判定します。[字句解析](src/sql/scanner.h)では同じバイト長の予約語だけを照合します。[主キー検索の測定と検証](../naxus-docs/development/dbms/sql-resume-read.md)

v5 で行の更新が続くとき、[待機中の書込担当](src/sql/storage/bridge.h)は自動確定の UPDATE で世代確認と最初の取得をまとめます。古い世代の拒否を受け、行を取得せず確定も要求していない場合にだけ、定義を取り直します。確定まで世代を固定し、WAL の同期と応答の検査を毎回行います。[読み手向けの一時領域](src/engine/snapshot/sql-latest.h)には、同じ書き手の直前の世代が残っていることを確認して、再利用したページと新しい末尾を反映します。[更新の測定と試験](../naxus-docs/development/dbms/sql-update-frame.md)

連続更新では同じ書込担当が直前の世代から保持している WAL の排他を再利用します。共有時の wal.d の排他と容量検査、保存先の再検査、取引ごとの WAL 同期は引き続き実行します。[継続と解放の試験](tests/unit/sql_slot.c)・[測定と判定](../naxus-docs/development/dbms/sql-wal-lock.md)

サーバーSQLの通常の v5 で書込担当を再利用する場合は、確定前に上限を検査した成功応答を保持し、DB 識別子と次の世代を確認した後に同じ内容を送ります。取消、競合、結果不明の際は破棄します。[応答上限と部分送信の試験](tests/unit/sql_receipt.c)・[変更別の性能](../naxus-docs/development/dbms/sql-admit-result.md)

確定要求は変更本体の前に固定部を付けて送ります。書込担当の再利用時は、種別を読んでから固定部の残りをまとめて取得します。本文の長さを検査するまでは本文を読みません。WAL の受理通知、同期と世代の確認は独立しています。[送信試験](tests/unit/sql_commit.c)・[受信試験](tests/unit/sql_commit_input.c)・[速度と WAL の追記位置](../naxus-docs/development/dbms/sql-commit-send.md)

再利用時に最初の取得から最後まで同じ世代を使える単表の検索では、[読取用の子が固定を解除](src/sql/storage/idle-view.h)し、最後の COPY の終端に解除通知を付けます。主キー等値・範囲・全件走査は0件でも通知します。二次索引の等値検索では索引を読み切り、最後の主キー1件を取得したときだけ通知します。索引が0件なら従来どおり別に解除します。接続側は通知の欠落や異常を検出したら失敗とし、子を回収して再送しません。次の文で必ず世代を再確認します。明示取引、隔離実行、結合、副問い合わせは対象外です。[受信の試験](tests/unit/sql_range.c)・[並行更新の試験](tests/server/check_sql_views.py)・[主キー等値検索の比較](../naxus-docs/development/dbms/sql-row-output.md)・[主キー範囲、全件走査、二次索引の比較](../naxus-docs/development/dbms/sql-range-park.md)

行の処理中に[接続の切断を確認](src/sql/session.c)します。次の要求が届いていても内容を消費せず、切断と通信エラーを検査します。期限と確認頻度、WAL への書込開始後に確定を続ける規則は従来どおりです。[試験](tests/unit/sql_disconnect.c)・[行取得と評価の内訳](../naxus-docs/development/dbms/sql-row-read.md)

`out/release/naxus-dbms init -d <dir>` でユーザー表0件の DB を作成します。`serve` の読取鍵に加え、変更鍵と管理鍵を別々に設定できます。単一 INTEGER 主キーの任意の表で CREATE TABLE、SELECT、複数行 INSERT、UPDATE、DELETE、RETURNING、一覧・定義参照を使えます。

API v5 では同じ世代で2表の INNER / LEFT JOIN、GROUP BY と HAVING、COUNT・SUM・MIN・MAX・AVG、非相関の IN・EXISTS を使えます。EXPLAIN SELECT は通常実行と同じ計画を返し、行を走査しません。例えば下記の2文を、空の DB で管理鍵を使って順に実行できます。

~~~sql
CREATE TABLE stock (id INTEGER PRIMARY KEY, units INTEGER);
EXPLAIN SELECT a.id, COUNT(b.id) AS matches
FROM stock AS a LEFT JOIN stock AS b ON a.units = b.id
GROUP BY a.id;
~~~

新規 DB は NXSQL002 です。表・列の変更、DROP TABLE、CREATE / DROP INDEX、名前付きの UNIQUE・CHECK・外部キー制約、等値検索、`\dt`・`\d`・`\di` に対応します。変更列は取引全体で128 KiB、内部64操作までです。超過した場合は全体を拒否します。旧 NXSQL001 は従来の API で利用できます。停止後に `out/release/naxus-dbms migrate -d <old> --to <new>` を実行すると別ディレクトリに移行できます。

対話・-f は同一接続で BEGIN、COMMIT、ROLLBACK を扱います。-c は1要求です。-f に --single-transaction を付けると明示的な取引制御を含まないファイル全体を1回で確定します。--json で機械可読の結果を得られます。変更結果が不明な場合は終了値2で停止します。自動再送はしません。

SQL 版は記事例と kv-bulk を含めず、既存の多段索引と WAL を共用します。ビルドは macOS arm64、固定 SDK、Xcode コマンドラインツール、Homebrew の json-c を使います。配置は JSON_C_PREFIX で変更できます。比較試験のみ PostgreSQL 19 を使用します。

```sh
py=.work/layout312/bin/python
"$py" -B -m tools.build.sql .work/sdk
"$py" -B -m tests.unit.check_sql_tokens
"$py" -B -m tests.server.check_sql_access
"$py" -B -m tests.server.check_sql_compat
"$py" -B -m tests.recovery.check_sql_interrupt .work/sdk
"$py" -B -m tests.recovery.check_sql_preview_interrupt .work/sdk
"$py" -B -m tests.concurrency.check_sql_branch .work/sdk
"$py" -B -m tests.server.check_sql_preview .work/sdk
"$py" -B -m tests.server.check_sql_compare .work/sdk
"$py" -B -m tests.server.check_sql_preview_limits .work/sdk
"$py" -B -m tests.server.check_sql
"$py" -B -m tests.server.check_sql_tables
"$py" -B -m tests.server.check_sql_transactions
"$py" -B -m tests.server.check_sql_alter
"$py" -B -m tests.server.check_sql_indexes
"$py" -B -m tests.server.check_sql_schema
"$py" -B -m tests.server.check_sql_queries
"$py" -B -m tests.server.check_sql_plans .work/sdk
"$py" -B -m tests.server.check_sql_query_sessions
"$py" -B -m tests.server.check_sql_query_limits
"$py" -B -m tests.server.check_sql_standalone .work/sdk
"$py" -B -m tests.recovery.check_sql_wal .work/sdk
```

共有索引の独立検査には、旧版を障害注入用に一時ビルドする `"$py" -B -m tests.concurrency.check_sql_tree .work/sdk` を使用します。

## M29.7 記事 API と復元

[比較結果、運用手順、復旧時間](../naxus-docs/development/dbms/operations.md)に試験範囲をまとめました。通常版をビルドしてから、専用 PostgreSQL と起動済みの DBMS 試験用 Ubuntu VM を使います。M27 の起動は不要です。

```sh
py=.work/layout312/bin/python
"$py" -B -m tests.integration.check_article_api
"$py" -B -m tests.integration.restore_vm
```

[論理バックアップ](tools/backup/articles.py)は単一の記事表の固定世代を保存します。復元先は未作成のディレクトリを指定し、検証後の table を新しい鍵で起動します。元の要求は自動再送しません。

## M29.6.1 ディレクトリ構成

[設計と再現手順](../naxus-docs/development/dbms/layout.md)に移行範囲をまとめました。以下のコマンドはリポジトリ直下で実行します。

| 場所 | 担当 |
|---|---|
| [src/engine](src/engine) | 操作別の処理、索引、ストレージ、世代、取引、WAL と復旧 |
| [src/server](src/server)・[src/client](src/client)・[src/protocol](src/protocol) | 接続受付・認証・権限、要求・応答、通信形式 |
| [src/cli](src/cli)・[src/platform](src/platform) | コマンド、OS ごとの処理、C FFI |
| [examples/articles](examples/articles) | 記事の型、制約、検索条件、結果の整列。現行版はビルド時に参照します。 |
| [tests](tests)・[benchmarks](benchmarks) | 正しさと障害の検査、継続的な性能比較 |
| [research](research)・[tools](tools) | 試作・旧実装、ビルド・計測・集計 |

`src/` に Python を置きません。試験と計測はルートから Python のモジュールとして実行します。通常版の実行ファイルは `out/release/kv-bulk` です。

```sh
py=.work/layout312/bin/python
"$py" -B -m tools.build.build .work/sdk
"$py" -B -m tests.unit.check_layout
"$py" -B -m tests.server.check_server
```

## M29.6 サーバーと Naxus クライアント

[サーバー](src/server/article-server.nx)と[クライアント](src/client/article-client.nx)は、所有者専用ディレクトリで通常版の article-load による表を扱います。article-server は標準入力から読取鍵と変更鍵を受け取り、article-client は 1 要求ごとに接続します。終了値は 0 成功、1 失敗、2 結果不明です。変更を自動再送しません。

[入出力・結果判定・再現手順](../naxus-docs/development/dbms/server.md)と[試験](tests/server/check_server.py)を参照してください。リポジトリ直下で通常版をビルド後、`.work/layout312/bin/python -B -m tests.server.check_server` を実行します。試験用の常駐化方式は使用しません。

## M29.5 記事の型とクエリ

[記事の制約・計画選択・絞り込み](examples/articles/article.nx)を Native で実行します。[実行例](tests/integration/check_articles.py)と[検証結果・未達事項](../naxus-docs/development/dbms/articles.md)を参照してください。専用ディレクトリで次の入口を使います。[公開記事の部分索引と操作別の比較](../naxus-docs/development/dbms/article-index.md)に、保存形式と正式採用を保留している理由があります。

- `article-load` は公開記事の部分索引を持つ試験形式 NXA2 / NXA3 を作ります。汎用 KV の変更コマンドはこの形式に書き込めません。従来形式の作成は `article-load-plain` です。旧形式を自動変換する処理はありません。
- `article-load-paired` は[2 世代の管理ファイルを使う検証用の表](../naxus-docs/adr/dbms/0024-paired-article-head.md)を新規作成します。公開記事の索引は `article-load` と同じです。NXD1 形式は旧版で開けません。通常の確定は管理ファイルの古い側だけを書き換えます。領域の拡張時は従来のファイル置換を行います。更新には `article-apply`、検索には `tx-view` を使います。
- いずれの取込も昇順の 2 列バイナリ COPY を受けます。キーは ID（4 バイト、1〜2,147,483,647）、値は公開状態（1 バイト、0 または 1）、点数（1 バイト、0〜96）、改訂番号（4 バイト、0〜2,147,483,647）、本文（0〜512 バイト）を連結します。整数はビッグエンディアンです。
- `article-apply` は下記の `tx-apply` と同じ取引形式です。挿入・更新は記事全体、削除はキーと空の値を渡します。型・範囲の違反は終了値 2 です。成功時に取引の処理時間 `transaction_ns` も返します。
- `tx-view` の指示 5 に、計画（0 自動、1 全件、2 範囲）、公開条件（0 非公開、1 公開、2 両方）、最低点の各 1 バイトと、ID 下限・上限の各 4 バイトを続けます。両端と最低点を含みます。点数降順、同点は ID 昇順で COPY を返します。結果の行データ合計が 64 MiB を超えると終了値 6 です。標準エラーに計画と理由、訪問行数 `visited`、本文取得件数 `bodies`、計画・実行時間の JSON、続いて通常の行数等の JSON が出ます。新形式の公開検索は自動で `public` を選びます。全件指定は比較のため全本文を取得し、範囲指定は葉の属性を先に調べます。

macOS arm64、開発 SDK、PostgreSQL 19.0 の `pg_config` を使います。回帰試験は規模別に `out/articles` と `out/articles-indexed` を上書きします。既存の KV 比較は別に実行します。

```sh
py=.work/layout312/bin/python
"$py" -B -m tools.build.build .work/sdk
"$py" -B -m tests.integration.check_articles
"$py" -B -m tests.regression.check_article_index
"$py" -B -m research.experiments.article_plan_probe
"$py" -B -m benchmarks.workloads.article_regression
"$py" -B -m benchmarks.workloads.article_regression --indexed
```

### 常駐時の比較と復旧

[混在負荷・メモリ・復旧の結果](../naxus-docs/development/dbms/article-soak.md)と[既存 KV の回帰調査](../naxus-docs/development/dbms/kv-attribution.md)を参照してください。上記のビルド後に リポジトリ直下で実行します。macOS の libproc と PostgreSQL 19.0 の libpq を使います。強制停止は試験で起動した専用プロセスと一時クラスタだけが対象です。

```sh
"$py" -B -m benchmarks.workloads.article_index_bench
"$py" -B -m benchmarks.workloads.article_soak
"$py" -B -m tools.reporting.report_article_soak
"$py" -B -m research.experiments.article_recovery
"$py" -B -m benchmarks.workloads.article_paced
"$py" -B -m research.storage.kv_attribution
"$py" -B -m tools.profiling.kv_cut_profile
```

`article_index_bench.py` は主キーのみと公開記事の部分索引ありを両 DB で比べます。挿入・更新・削除は各 1 行を別々に確定し、公開検索までを 1 組とします。既定では各 5,000 組を 2 回、結果は `out/article-index` です。

[公開記事索引の差分更新](../naxus-docs/development/dbms/article-delta.md)は、挿入と削除では残る区間を移し、更新では公開対象の出入りを反映します。両 DB に部分索引を作成し、再構築との比較には `"$py" -B -m benchmarks.workloads.article_index_bench --rebuild`、遅い書き込みの内訳には `"$py" -B -m tools.profiling.article_delta_profile` を個別に実行します。比較用の変更と計測処理を一時コピーに限定し、結果を `out/article-delta` に保存します。

[同期の対照試験](../naxus-docs/development/dbms/article-sync.md)は `"$py" -B -m research.experiments.article_sync_probe` と `"$py" -B -m tools.reporting.report_article_sync` の順に実行します。PG を挟む試験は `"$py" -B -m benchmarks.workloads.article_sync_pg` です。出力先は `out/article-sync` です。同じ操作を両方式に順番に渡すため、通常の速度比較と分けてください。

[明示取引の確定処理の比較](../naxus-docs/development/dbms/article-commit.md)では、一時コピーで単独操作の受信と WAL 追記、同期書き戻しの実行スレッド、管理ファイルの一時名を変えます。通常版の応答条件は変わりません。下記は リポジトリ直下で個別に実行します。全規模の比較では初期表を 8 か所に複製します。1,000 万件では試験用に約 60 GiB の空き領域を使用しました。

```sh
"$py" -B -m tests.regression.check_article_commit
"$py" -B -m research.experiments.article_commit_probe
"$py" -B -m tools.profiling.article_commit_phases
"$py" -B -m research.experiments.article_commit_probe --report-only --require-pg all
```

結果は `out/article-commit` に保存します。最後のコマンドは 3 案併用時の中央値・p95・p99 のいずれかが PG より長ければ終了値 1 を返します。以前の単独 KV との経路比較と保存先の入替試験は、上記資料に手順を記載しています。

`article_soak.py` は各規模で 3 万組を 4 回、`article_paced.py` は主キーのみの 10 万件で毎秒 200 組を 5 分間実行します。結果を `out/article-soak` に保存し、中央値・p95・p99 のどれかが PG より遅い場合は終了値 1 を返します。各試験は個別に実行してください。`article_recovery.py` は検算による WAL 増加を分離する PG 単独の追試です。KV の結果は `out/kv-attribution` に保存されます。計測用の常駐バイナリは一時コピーから作成し、通常のコマンドの排他・応答条件を変えません。

### 管理ファイルを 2 世代で再利用する試験

[更新 p99 の内訳と PostgreSQL との比較](../naxus-docs/development/dbms/article-head.md)を参照してください。上記のビルド後に リポジトリ直下で順に実行します。通常の計測と診断用ビルドは別の巡で走ります。出力は `out/article-head` です。1,000 万件では一時表を含め約 40 GiB を使用しました。

```sh
"$py" -B -m tests.regression.check_article_head
"$py" -B -m research.experiments.article_head_bench
"$py" -B -m research.experiments.article_head_io
"$py" -B -m research.experiments.article_head_pg
"$py" -B -m tools.reporting.report_article_head
"$py" -B -m research.experiments.article_head_bench --report-only --require-pg
```

`article_head_io.py` は直前の測定で作った診断用バイナリを使います。`article_head_pg.py` は専用クラスタで書き込み中とチェックポイント時の同期回数を分けて調べます。前回の試行データを含める場合は `report_article_head.py` に `--history out/article-commit/rotated-10000000-50-4.json` を追加します。最後の判定は通常計測の中央値、p95、p99 のどれかが PG より長ければ終了値 1 です。既存 KV の回帰試験は引き続き別に実行します。変更前の計測用バイナリが残っている場合は `"$py" -B -m research.experiments.article_head_kv out/article-commit/base` で変更後の `out/article-head/base` と交互に KV を実行できます。

### WAL の同期と記事表の書き戻しを分ける試験

[確定時の待ち時間と復旧の調査](../naxus-docs/development/dbms/article-wal.md)では、専用バイナリと一時表に限定して WAL の同期後に応答します。最大 64 取引ごとの本体書き戻しはその取引の応答時間に含めます。実験用 WAL は通常版と互換性がありません。既存の表には使用しません。通常版をビルド後に リポジトリ直下で実行します。

```sh
"$py" -B -m tests.recovery.check_article_wal
"$py" -B -m research.experiments.article_wal_probe
"$py" -B -m research.experiments.article_wal_probe --rounds 159
"$py" -B -m research.experiments.article_wal_probe --report-only --require-pg
```

出力は `out/article-wal` です。最後の判定は既定の測定で中央値・p95・p99 のいずれかが PG より長ければ終了値 1 です。

### 確定世代の接続間共有とバックグラウンド書き戻し

[比較結果と復旧試験](../naxus-docs/development/dbms/article-background.md)・[設計判断](../naxus-docs/adr/dbms/0025-article-background.md)。通常版をビルドした後に リポジトリ直下で実行します。試験専用の NXA 表、NWX1 ログ、書き手 1 接続・読み手 2 接続を使います。通常のコマンドの動作は変更しません。

```sh
"$py" -B -m tests.recovery.check_article_background
"$py" -B -m research.experiments.article_background
"$py" -B -m research.experiments.article_background --rounds 160
"$py" -B -m benchmarks.workloads.article_contention
"$py" -B -m research.experiments.article_background_recovery
"$py" -B -m research.experiments.article_background --report-only --require-pg
"$py" -B -m research.experiments.article_background --report-only --rounds 160 --require-pg
"$py" -B -m benchmarks.workloads.article_contention --report-only --require-pg
```

出力は `out/article-background` です。同時要求と復旧の試験には直前に作成した計測用バイナリが必要です。最後の 3 行は独立した性能判定で、各測定の中央値・p95・p99 のどれかが PostgreSQL より長ければ終了値 1 です。

### 公開記事の検索 p99 と確定済みの値の参照

[区間計測・操作別の比較](../naxus-docs/development/dbms/article-read.md)・[設計判断](../naxus-docs/adr/dbms/0026-article-public-cache.md)。上と同じ環境で実行します。全件取得後に専用スレッドを起動する版は `out/article-read-lazy`、`--workers --eager` で最初から起動する版は `out/article-read-workers` に出力します。`--unprimed` では出力先にも `-unprimed` が付きます。比較用に `--workers` と `--eager` の両方を省くと、受付順を変える案を `out/article-read` に出力します。

```sh
"$py" -B -m tests.regression.check_article_read
"$py" -B -m tools.profiling.article_read_profile
"$py" -B -m tools.profiling.article_read_profile --warm
"$py" -B -m tools.profiling.article_read_profile --warm --improved
"$py" -B -m research.cache.article_read --workers
"$py" -B -m research.cache.article_read --workers --eager
"$py" -B -m research.cache.article_read --workers --eager --rounds 160
"$py" -B -m research.cache.article_read --workers --eager --unprimed
"$py" -B -m benchmarks.workloads.article_contention --read --workers --eager
"$py" -B -m research.cache.article_read --workers --unprimed
"$py" -B -m benchmarks.workloads.article_contention --read --workers
"$py" -B -m research.cache.article_read --workers --report-only --require-pg
"$py" -B -m research.cache.article_read --workers --eager --rounds 160 --report-only --require-pg
"$py" -B -m research.cache.article_read --workers --unprimed --report-only --require-pg
"$py" -B -m benchmarks.workloads.article_contention --read --workers --report-only --require-pg
```

最後の 4 行は独立した回帰判定です。いずれも中央値・p95・p99 のうち 1 指標でも PostgreSQL より長ければ終了値 1 です。区間計測は macOS の同一時計を使います。`--improved` は最初からスレッドを起動する試作です。

### 全件の事前読込なしで公開記事の本文を保持する試験

[検証結果](../naxus-docs/development/dbms/article-demand.md)・[設計判断](../naxus-docs/adr/dbms/0027-article-demand.md)。通常版をビルドした後、上と同じ環境で リポジトリ直下から実行します。従来版は全件取得後に切り替える版です。どの方式にも全件の準備検索を送りません。

```sh
"$py" -B -m tests.regression.check_article_demand
"$py" -B -m research.cache.article_read --demand ranges
"$py" -B -m research.cache.article_read --demand packed
"$py" -B -m benchmarks.workloads.article_contention --demand packed
"$py" -B -m research.cache.article_read --demand packed --rounds 160
"$py" -B -m research.cache.article_read --demand prefix
"$py" -B -m benchmarks.workloads.article_contention --demand prefix
```

`ranges` は取得済み区間だけを保持します。`packed` では初期登録時に公開行の本文をまとめて配置し、`prefix` はさらに検索範囲の先頭が取得済みならその部分を再利用します。結果は `out/article-demand-方式名` に出力します。各比較コマンドに `--report-only --require-pg` を追加すると保存結果から再判定し、中央値・p95・p99 のどれかが PostgreSQL より長ければ終了値 1 です。

## M29.2〜4 の統合版

現行の入口は [CLI](src/cli/commands.nx) です。[統合結果と回帰試験](../naxus-docs/development/dbms/integration.md) に実行手順と制約をまとめました。旧試作の `research/transactions` とは保存形式が異なります。

DB 専用ディレクトリで `kv-bulk load-reuse` に昇順のバイナリ COPY を渡してから以下を実行します。数値は符号なしビッグエンディアン、ブロックは 4 バイトの長さとそのバイト数の本体です。標準エラーの JSON から `ready` のある行を読み、`token` と `seq` を 64 ビット整数として保持します。

- [tx-view](src/engine/snapshot/session.h) は標準入力の 1 バイトの指示を EOF まで受けます。3 は全件、4 は続く COPY ブロックの各行を下限・上限とする両端を含む範囲です。点検索では両端を同じキーにします。指示ごとに標準出力へ COPY を返します。
- [tx-apply と tx-commit](src/engine/transaction/group.h) は `token` と `seq` 各 8 バイト、取引ブロック 1 個、EOF を受けます。取引本体は操作数 4 バイト（1〜64）と、各操作の番号 1 バイトおよび COPY ブロックです。6 は挿入、7 は更新、8 は削除（空の値）です。取引本体は最大 64 MiB + 21 バイトです。前者は全体を排他し、後者は並行準備後に再照合します。
- [tx-replace-if](src/engine/compare/value.h) は期待行と更新行の COPY ブロック各 1 個と EOF を受けます。両方とも同じキーの 1 行に限ります。

更新成功時は標準エラーに `committed` と `token` を出力し、終了値 0 を返します。9 はロック競合、10 は世代または値の不一致、4 は比較対象の不在、11 は更新・削除対象の不在、5 は重複です。応答喪失時は再読込して反映を確認します。[実行例と障害試験](tests/concurrency/check_transactions.py)および[性能回帰](tests/regression/check_performance.py)を参照してください。

## M29.1.2 キーと値の変換

[変換処理](research/codec/src/kv-copy.nx)を Native で実装しました。比較相手が同じ入力を独立に生成できるように、PostgreSQL のバイナリ COPY のうち、キーと値がともに `bytea` の 2 列を扱います。製品用のディスク形式は未決定です。[PostgreSQL との違いと試験結果](../naxus-docs/development/dbms/kv-copy.md)を参照してください。

- `encode` はバイト列と[各キー・値の位置と長さ](research/codec/src/kv-span.nx)を受け取ります。出力には空のリストを指定します。全件を検査した後で出力を始めます。`decode` は末尾まで検査した後に位置と長さの一覧を置き換えます。どちらも入力が不正なら `false` を返し、既存の出力を変更しません。
- `find` はキーが一致した行の番号を返し、見つからない場合や無効な参照には `-1` を返します。`copyValue` は指定した行の値だけを空の出力先へコピーします。入力は利用中に変更せず、別の入力に替えるときは呼び出し側が新しい正の世代番号を割り当てます。同じ番号の誤用を自動検出する機能はありません。
- API の版は引数で指定し、現在は 1 だけを受け付けます。COPY のフラグと拡張長はともに 0 とします。キーは 1〜256 バイトで重複不可、値は 0〜65,536 バイトです。NULL は不可です。1 回の変換は最大 256 件、ヘッダーと終端を含めて 1 MiB までです。これらは今回の検証範囲です。

macOS arm64、Python 3.9 以降、開発 SDK（`719bbc9`）でリポジトリ直下から実行します。最初のコマンドは [Native 単体試験](research/codec/src/kv-copy.test.nx)、Debug・Release のビルド、[独立した期待値との照合](research/codec/check.py)を行います。測定は Release を使い、結果は `research/codec/out/timing.csv` と `research/codec/out/rss.csv` に上書きします。

```sh
python3 -B research/codec/check.py .work/sdk
python3 -B research/codec/measure.py
python3 -B research/codec/measure.py --report
```

PostgreSQL とも照合する場合は、試験専用の Compose プロジェクトが停止した状態から以下を実行します。サーバーでの出力、Naxus からの取り込み、上限の違いを接続ごとの一時表で検査します。通常の永続表は変更しません。

```sh
(
    set -eu
    cd benchmarks
    sh lab.sh ps
    lab_compose() { docker compose --env-file out/lab.env -f docker/compose.yaml "$@"; }
    trap 'lab_compose stop pg' EXIT
    lab_compose up -d pg
    for attempt in $(seq 1 45); do
        if lab_compose exec -T pg pg_isready -U postgres -d lab >/dev/null; then break; fi
        sleep 1
    done
    python3 -B ../research/codec/check.py ../.work/sdk --postgres
)
```

[試験用の実行ファイル](research/codec/src/main.nx)は一時ディレクトリで入力と検算用の出力を受け渡します。ファイル操作とプロセス起動は[変換時間の測定](research/codec/measure.py)から除外します。

## M29.1.3 ファイルの新規作成と再読込

[ファイルの読み込みと保存準備](research/codec/src/kv-files.nx)と[コマンド](research/codec/src/main.nx)は前節の変換処理を使います。1 ファイルは最大 256 件、合計 1 MiB です。macOS arm64 でリポジトリ直下から実行します。

```sh
python3 -B research/codec/check_files.py .work/sdk
python3 -B research/codec/measure_files.py
python3 -B research/codec/measure_files.py --report
```

[ファイル試験](research/codec/check_files.py)は通常の SDK で別プロセスでの復元、名前付きパイプでの分割読み込み、既存ファイルの保護、同じパスへの同時保存を確認します。次に一時ディレクトリに SDK と試験対象をコピーし、[試験用の I/O](research/codec/tests/io_test.h)で読み込み・書き込み・close の失敗を再現します。元の SDK は変更しません。PostgreSQL とも照合する場合は前節の Compose 手順の最後の Python コマンドを `python3 -B ../research/codec/check_files.py ../.work/sdk --postgres` に替えてください。

[保存と再読込の測定](research/codec/measure_files.py)は上の試験で作った Release 実行ファイルを使います。毎回別のプロセスを起動し、実行時間とピーク RSS を別々に測定します。`research/codec/out/files-timing.csv` と `research/codec/out/files-rss.csv` は再測定時に上書きされます。[検証結果と測定範囲](../naxus-docs/development/dbms/kv-files.md)を参照してください。

1 MiB の入力で、読み込んだ配列を毎回参照する版と、有効範囲を一度だけ `Slice<u8>` で渡す版を比較できます。変更前のソースを一時ディレクトリに展開し、同じ SDK でビルドします。保存・再読込とも各版を 2 回ずつ予熱し、実行順を交互に入れ替えて 12 組ずつ測ります。再集計には `research/codec/out/files-compare.csv` を使用します。

```sh
(
    set -eu
    baseline=$(mktemp -d)
    git archive a5599cf codec | tar -x -C "$baseline"
    sdk="$PWD/.work/sdk"
    (cd "$baseline/codec" && "$sdk/bin/naxus" build --release)
    python3 -B research/codec/measure_files.py --compare "$baseline/codec/out/release/kv-copy"
    python3 -B research/codec/measure_files.py --compare-report
)
```

### 2 件を保存する例

試験後、次の例をリポジトリ直下から実行できます。作成した一時ディレクトリのパスを最初に表示します。

```sh
(
    set -eu
    exe="$PWD/research/codec/out/release/kv-copy"
    work=$(mktemp -d)
    printf '%s\n' "$work"
    cd "$work"
    printf '\001' > key1
    printf '\002' > key2
    printf '\000\377' > value1
    : > value2
    "$exe" save articles.bin key1 value1 key2 value2
    "$exe" inspect articles.bin
    "$exe" load articles.bin fields.bin
    "$exe" get articles.bin key1 result
    cmp value1 result
    "$exe" get articles.bin key2 empty
    cmp value2 empty
)
```

| コマンド | 動作 |
|---|---|
| `save 保存先 [キーファイル 値ファイル]...` | 全入力を検査して新規保存します。引数の組を省くと 0 件を保存します。 |
| `inspect 保存元` | ファイル全体を読み込んで検査し、各キーと値のバイト数を順に 1 行ずつ出力します。 |
| `load 保存元 出力先` | 全件のキーと値を順に連結して新規ファイルに書き出します。区切りは `inspect` と同じ標準出力の長さから復元できます。 |
| `get 保存元 キーファイル 出力先` | 指定したキーの値だけを新規ファイルに書き出します。空値なら 0 バイトのファイルができます。不在なら出力ファイルを作りません。 |

終了値は成功 0、引数エラー 1、不正な入力 2、内部検算の失敗 3、キー不在 4、入出力エラー 7 です。入出力エラーでは操作名とパスを標準出力に記録します。既存ファイルには上書きしません。途中失敗時には新規ファイルの一部または全部が残る場合があります。呼び出し側は終了値を確認し、失敗時には別の新規パスに再試行してください。正常終了後の再読込を対象とし、電源断時の永続性は保証していません。

## M29.1.4 更新と削除

[更新処理](research/codec/src/kv-edit.nx)は読み込んだデータをメモリで編集し、操作列の最後に全件を別の新規ファイルに保存します。元ファイルは保持されます。[検証結果と PostgreSQL との比較](../naxus-docs/development/dbms/kv-edits.md)に上限付近の結果と、1 件の変更で書き直す量をまとめました。

リポジトリ直下から前節と同じ macOS arm64 と SDK で実行します。最初のコマンドは [Native 単体試験](research/codec/src/kv-edit.test.nx)を含みます。次の[操作列の試験](research/codec/check_edits.py)は Debug・Release それぞれで参照モデルと照合し、試験用にコピーした SDK で途中失敗も再現します。PostgreSQL とも照合する場合は M29.1.2 の Compose 手順の最後の Python コマンドを `python3 -B ../research/codec/check_edits.py ../.work/sdk --postgres` に替えます。

```sh
python3 -B research/codec/check.py .work/sdk
python3 -B research/codec/check_edits.py .work/sdk
```

### 操作の指定

`kv-copy edit 保存元 新規保存先 操作...` に 1 操作以上を指定します。キーと値はどちらもファイルのパスです。以下の操作を左から順に実行します。

| 操作 | 結果 |
|---|---|
| `add キー 値` | 末尾に追加し `add` を出力します。既存キーなら `exists` です。 |
| `replace キー 値` | 順序を保って上書きし `replace` を出力します。不在なら `missing` です。 |
| `delete キー` | 1 件削除して `delete` を出力します。不在なら `missing` です。 |
| `get キー` | その時点の値を取得し、検算用に `found`、長さ、各バイトの 10 進値を 1 行ずつ出力します。空値は `found` と `0`、不在は `missing` です。 |

`exists`、`missing`、件数または保存サイズ超過の `limit` では状態を変えず、次の操作に進みます。変更が 0 件でも最後に新規保存します。空キーや個別の長さ超過は終了値 2、引数不備は 1 で停止し、保存先を作りません。**操作ごとの標準出力はメモリ上の結果です。保存成功は終了値 0 で確認します。** 入出力エラーは終了値 7 で、書き込みや close の失敗時は新規ファイルが残る場合があります。

### 旧ファイルと編集後のファイルを確認する例

```sh
(
    set -eu
    exe="$PWD/research/codec/out/release/kv-copy"
    work=$(mktemp -d)
    printf '%s\n' "$work"
    cd "$work"
    printf '\001' > k1
    printf '\002' > k2
    printf '\003' > k3
    printf '\000\377' > original
    printf '\376' > updated
    : > empty
    "$exe" save A k1 original k2 empty
    "$exe" edit A B get k2 get k3 replace k1 updated delete k2 add k3 empty
    "$exe" get B k1 value
    cmp updated value
    "$exe" get B k3 blank
    cmp empty blank
    if "$exe" get B k2 missing; then exit 1; else test "$?" -eq 4; fi
    test ! -e missing
    "$exe" get A k1 previous
    cmp original previous
    "$exe" get A k2 kept
    cmp empty kept
)
```

### 1 件の変更と再保存の測定

[測定処理](research/codec/measure_edits.py)は Release で、1 バイトの値の追加・上書き・削除を別々に実行します。PostgreSQL の試験を停止してから計測します。`--compare` は一時ディレクトリで同じ長さの値も追記する版を作り、通常版と同じ SDK でビルドします。両方で同じ 1 MiB の入力と出力を検算します。

```sh
python3 -B research/codec/measure_edits.py --compare .work/sdk
python3 -B research/codec/measure_edits.py
python3 -B research/codec/measure_edits.py --compare-report
python3 -B research/codec/measure_edits.py --report
```

`research/codec/out/edits-compare.csv`、`edits-timing.csv`、`edits-rss.csv` は測定時に上書きします。末尾の 2 コマンドは既存結果を再集計します。

## M29.2 部分更新と主キー索引

キー順に並べた行のまとまりを「葉」と呼び、各葉の最小キーとファイルの位置を[索引](research/codec/src/page-index.nx)に保存します。[部分更新](research/codec/src/kv-pages.nx)では、対象の葉を新しい世代に書き出してから索引を保存します。変更のない葉は以前の世代を参照します。1 世代だけを別ディレクトリに移すと、参照先が失われる場合があります。

[Native の検証結果](../naxus-docs/development/dbms/storage.md)と[PostgreSQL の索引選択・本文配置](../naxus-docs/development/dbms/access.md)を参照してください。固定 SDK、macOS arm64、Python 3.9 以降でリポジトリ直下から実行します。

```sh
python3 -B research/codec/check.py .work/sdk
python3 -B research/codec/check_pages.py .work/sdk
python3 -B research/codec/measure_pages.py
python3 -B research/codec/measure_pages.py --report
```

[試験](research/codec/check_pages.py)は一時ディレクトリを使って Debug・Release で実行します。PostgreSQL とのファイル交換を含める場合は M29.1.2 の Compose 手順の最後を `python3 -B ../research/codec/check_pages.py ../.work/sdk --postgres` に替えます。停止後に[計測](research/codec/measure_pages.py)を行います。Release で全件保存と 3 種類の保存単位を測り、`research/codec/out/pages.json` に上書きします。`--report` は再集計だけを実行します。

### ページの操作

世代は 1〜999999999 の整数を先頭の 0 なしで指定します。`g1` などの新規ディレクトリをカレントディレクトリに作成します。キー・値はファイルのパスです。

| コマンド | 動作 |
|---|---|
| `page-init 新世代 目標バイト数 COPYファイル` | M29.1 の保存ファイルをキー順に並べ、4,096・8,192・16,384 のいずれかを目標に分割します。 |
| `page-get 世代 キー 出力先` | 索引と該当する葉を読み、値を新規ファイルに保存します。 |
| `page-scan 世代 出力先` | 全葉を順に読み、全キーの索引位置を検査しながら 2 列のバイナリ COPY を新規出力します。 |
| `page-add 旧世代 新世代 キー 値` | 不在キーを追加します。 |
| `page-replace 旧世代 新世代 キー 値` | 既存キーの値を変更します。 |
| `page-delete 旧世代 新世代 キー` | 既存キーを削除します。 |

新世代は旧世代より大きい番号を指定します。終了値は成功 0、引数エラー 1、不正入力 2、内部検算失敗 3、不在 4、重複 5、葉数の超過 6、入出力失敗 7 です。保存に失敗した世代にはファイルが残る場合があります。終了値を確認し、再試行には未使用の番号を使います。自動的な最新世代の選択、不要ファイルの回収、永続化の同期は行いません。

1 葉は最大 128 件、1 世代は最大 1,024 葉です。目標を超える 1 行は単独で保存します。キーと値の上限は M29.1 と同じです。`page-init` には M29.1 の 256 件、1 MiB の制限があります。追加によってこれを超えた `page-scan` 出力は PostgreSQL に取り込めますが、`page-init` の入力範囲を超えます。

### 部分更新と旧世代の確認

```sh
(
    set -eu
    exe="$PWD/research/codec/out/release/kv-copy"
    work=$(mktemp -d)
    printf '%s\n' "$work"
    cd "$work"
    printf a > ka
    printf b > kb
    printf z > updated
    dd if=/dev/zero of=body bs=3000 count=1 2>/dev/null
    "$exe" save initial ka body kb body
    "$exe" page-init 1 4096 initial
    "$exe" page-replace 1 2 kb updated
    "$exe" page-get 2 kb latest
    cmp updated latest
    "$exe" page-get 2 ka shared
    cmp body shared
    "$exe" page-scan 1 old
    cmp initial old
    "$exe" page-delete 2 3 ka
    "$exe" page-add 3 4 ka body
    "$exe" page-scan 4 restored
    "$exe" save expected ka body kb updated
    cmp expected restored
)
```

## M29.3 単一書き手のトランザクションと復旧

[更新処理](research/transactions/src/main.nx)は M29.2 の葉と索引を再利用します。[公開世代の検査](research/transactions/src/snapshot.nx)と[同期・排他用の C コード](research/transactions/sync.c)を組み合わせ、最後に `CURRENT` を 1 回置き換えます。[検証結果と障害モデル](../naxus-docs/development/dbms/recovery.md)を参照してください。対象はプロセスの強制終了と指定した入出力エラーです。電源断時の永続性は未確認です。

### ビルドと試験

macOS arm64、Xcode Command Line Tools、Python 3.9 以降と固定 SDK でリポジトリ直下から実行します。[ビルド](research/transactions/build.py)は一時ディレクトリに M29.2 のソースと M29.3 の CLI を集めてリンクします。`--faults` を付けると一時コピーした SDK で試験専用版も作ります。元の SDK と通常版に障害注入は入りません。

```sh
python3 -B research/transactions/build.py .work/sdk --faults
python3 -B research/transactions/check_tx.py
python3 -B research/transactions/measure.py
python3 -B research/transactions/measure.py --report
```

- [復旧試験](research/transactions/check_tx.py)は専用の一時ディレクトリで Debug と Release を検査します。試験プロセスだけを強制終了させます。停止位置は `research/transactions/out/recovery.json` に記録します。
- [計測](research/transactions/measure.py)は通常の Release 版で 8 件の個別確定と一括確定、復旧を測ります。別走行で同期回数を数えます。`research/transactions/out/timing.json` に出力し、`--report` で再集計します。
- [PostgreSQL 19 との照合](research/transactions/check_postgres.py)は Docker を使います。比較基盤と同じダイジェストの `postgres:19` がローカルにある状態で `python3 -B research/transactions/check_postgres.py` を実行します。外部ネットワークと既存の DB を使わず、新規コンテナを 6 回強制終了・再起動し、終了時に専用の匿名ボリュームごと削除します。結果は `research/transactions/out/postgres.json` に保存します。

### 一括確定の例

上のビルドと M29.1.2 のビルド後に実行します。DB 専用の空ディレクトリを用意し、キー、値、入出力ファイルは外に置きます。

```sh
(
    set -eu
    copy="$PWD/research/codec/out/release/kv-copy"
    tx="$PWD/research/transactions/out/release/kv-tx"
    work=$(mktemp -d)
    printf '%s\n' "$work"
    mkdir "$work/db"
    cd "$work/db"
    printf a > ../a
    printf b > ../b
    printf c > ../c
    printf old > ../old
    printf new > ../new
    "$copy" save ../initial ../a ../old ../b ../old
    "$tx" init 4096 ../initial
    "$tx" apply 1 replace ../a ../new delete ../b add ../c ../old
    test "$("$tx" recover)" = 4
    "$tx" scan ../result
    "$copy" save ../expected ../a ../new ../c ../old
    cmp ../expected ../result
)
```

| コマンド | 動作 |
|---|---|
| `init 目標バイト数 COPYファイル` | 空ディレクトリ限定で世代 1 を作ります。M29.2 の入力制限と 3 通りのサイズを引き継ぎます。 |
| `apply 期待世代 操作...` | 現在の世代が一致する場合に限り、1 件以上の `add キー 値`、`replace キー 値`、`delete キー` を順に実行します。不在や重複があれば全体の公開を取りやめます。 |
| `recover` | `CURRENT`、対象の索引、全参照先の葉を検査し、DB ディレクトリを再同期して世代番号を表示します。 |
| `scan 出力先` | 公開中の全行を主キー順のバイナリ COPY で新規出力します。 |

`init` と `apply` は確定した世代番号を出力します。成功は終了値 0 で確認します。世代は操作ごとに進み、未公開のファイルが残ると番号が飛びます。前の番号から予測せず、返された番号を次の期待世代に使います。

- 終了値 1〜7 は M29.2 と共通です。2 は公開済みのデータ破損、6 は世代番号の枯渇も含みます。9 は排他取得失敗、10 は期待世代の不一致または空でない場所への初期化です。
- 終了値 8 または強制終了で確定の成否が分からないときは `recover` と `scan` で確認します。失敗した初期化で `CURRENT` が作られていない場合は、内容を保全し、別の空ディレクトリでやり直します。
- `g*` と `pending.*` の残存ファイルは自動回収しません。途中世代が確定後も必要な葉を持ちます。DB 内で `page-*` コマンドを併用したり、個別の世代を削除したりしないでください。

## M29.4 並行読込と更新競合

[M29.4 の検証結果と PostgreSQL との比較](../naxus-docs/development/dbms/concurrency.md)に、読み取りの分離、更新の前提、再試行の回数と費用をまとめています。既存の `apply`、`scan`、`recover` は引き続きコマンド全体を排他制御します。新しいコマンドは同じ `kv-tx` に含まれます。

| コマンド | 動作 |
|---|---|
| `view 操作...` | 開始時に `CURRENT` を一度だけ読み、同じ世代で `scan 出力先` と `get キー 出力先` を 1 回以上実行します。成功時に読み取った世代番号を表示します。 |
| `commit 期待世代 操作...` | `apply` と同じ更新を、ほかの書き手と並行して準備します。世代ディレクトリの予約時と、公開直前の照合から最終同期まで排他ロックを取得します。 |
| `replace-if キー 期待値 新しい値` | 排他ロックを取得して、現在の値が期待値とバイト単位で一致する場合だけ 1 行を置き換えます。ほかのキーの変更や、値が変化して元に戻った履歴は検出しません。 |

キー・値・期待値にはファイルのパスを指定します。DB の外に置き、コマンド完了まで内容を固定します。`view` の各出力先は新規パスを指定します。途中失敗時は先に作成された出力も破棄してください。更新は終了値 0 で成功し、公開した世代番号を表示します。

- 読み取りと更新の判断を対応させるには、同じ `view` で必要な全項目を取得し、そこで得た世代を `apply` または `commit` に指定します。他の行の状態に依存する更新に `replace-if` は使えません。
- 終了値 9 はロック競合、10 は世代または期待値の不一致です。更新を再試行する場合は読み取りからやり直し、更新内容を再計算します。終了値 8 や応答がなかった場合は、先に復旧して結果を確認してください。
- `view` は更新時のロックを取得しません。読み取り中のファイルは旧世代を残すことで維持します。失敗した書き手が残したファイルも含め、自動回収は未実装です。

### 実行順を制御した試験と負荷測定

M29.3 と同じ環境でリポジトリ直下から実行します。PostgreSQL の試験だけ Docker が必要です。比較基盤と同じローカルイメージを使い、使い捨てコンテナに 3 接続します。試験終了時にコンテナと専用の匿名ボリュームを削除します。

```sh
python3 -B research/transactions/build.py .work/sdk --faults
python3 -B research/transactions/check_tx.py
python3 -B research/transactions/check_concurrency.py
python3 -B research/transactions/check_concurrency_pg.py
python3 -B research/transactions/measure_concurrency.py
python3 -B research/transactions/measure_concurrency.py --report
```

[並行試験](research/transactions/check_concurrency.py)は試験専用版を指定位置で一時停止し、別プロセスの完了を確認して再開します。[PostgreSQL 試験](research/transactions/check_concurrency_pg.py)は 3 つの分離レベルで読み取り、更新、削除を検証します。[負荷測定](research/transactions/measure_concurrency.py)は通常の Release 版で実行し、すべての読取結果と成功した更新の履歴を照合します。出力先は `research/transactions/out/` の `concurrency.json`、`concurrency-pg.json`、`concurrency-load.json` です。`--report` は保存した履歴を再検査して集計します。

### 古い世代での更新を拒否する例

M29.1.2 と M29.4 のビルド後に実行します。

```sh
(
    set -eu
    copy="$PWD/research/codec/out/release/kv-copy"
    tx="$PWD/research/transactions/out/release/kv-tx"
    work=$(mktemp -d)
    printf '%s\n' "$work"
    mkdir "$work/db"
    cd "$work/db"
    printf a > ../a
    printf b > ../b
    printf old > ../old
    printf new > ../new
    "$copy" save ../initial ../a ../old ../b ../old
    "$tx" init 4096 ../initial
    gen=$("$tx" view get ../a ../before-a get ../b ../before-b)
    "$tx" commit "$gen" replace ../a ../new
    if "$tx" commit "$gen" replace ../b ../new; then exit 1; else test "$?" -eq 10; fi
    "$tx" replace-if ../b ../before-b ../new
    "$tx" view scan ../result
    "$copy" save ../expected ../a ../new ../b ../new
    cmp ../expected ../result
)
```

## 多段索引と大量取込

[索引の構築](src/engine/bulk-load/bulk-tree.nx)、[読込と末尾の再開](src/engine/select/tree-reader.nx)、[入力検査](src/engine/storage/buffers.nx)を Native Naxus で実装しました。[C の補助処理](src/platform/common/io.c)は固定バッファの操作、入出力、CRC32、確定位置の管理、排他、同期・公開と時計を担当します。[初回の比較](../naxus-docs/development/dbms/bulk.md)と[末尾追加の改善と PostgreSQL との再比較](../naxus-docs/development/dbms/append.md)を参照してください。M29.2〜4 の保存先と形式は独立しています。既存の `kv-tx` の上限や操作は変わりません。

macOS arm64、APFS、Xcode Command Line Tools、Python 3.9 以降と上記の SDK を使います。比較にはネイティブ版 PostgreSQL 19 の `pg_config`、同じ配布物のサーバーとクライアントが必要です。リポジトリ直下で一般ユーザーとして実行します。

```sh
python3 -B -m tools.build.build .work/sdk
python3 -B -m tests.integration.check_bulk
python3 -Bu -m tests.concurrency.check_publication .work/sdk
python3 -Bu -m benchmarks.workloads.compare --smoke
python3 -Bu -m benchmarks.workloads.compare
python3 -B -m tools.reporting.report
python3 -B -m tools.reporting.report --csv
python3 -Bu -m tools.profiling.append_profile .work/sdk
python3 -Bu -m benchmarks.workloads.append_series --sdk .work/sdk
python3 -B -m benchmarks.workloads.append_series
```

[比較処理](benchmarks/workloads/compare.py)は `/private/tmp` の新しい専用ディレクトリに、[外部接続を無効にした一時クラスタ](tests/fixtures/cluster.py)と Naxus の作業領域を作ります。作業前に数十 GB の空きを確保してください。起動中の別の PostgreSQL は使いません。終了時に検証用クラスタを止めて専用領域を削除します。予備試験は 10 万件を 1 回、本試験は 10 万・100 万・1,000 万件を各 4 回実行し、`out/smoke.jsonl` と `out/comparison.jsonl` をそれぞれ上書きします。[集計](tools/reporting/report.py)は本試験の件数、実行順、試行数、走査量、主キー索引の利用を検査します。

[末尾追加の内訳](tools/profiling/append_profile.py)は別ディレクトリに計測用の Release を作り、各規模で 1,000 件ずつ 10 回続けて追加します。最後に全件を照合し、内訳は `out/append-parts.csv` に保存します。本比較にはこの時間を含めません。

[連続追加試験](benchmarks/workloads/append_series.py)は、旧版 `2300583` のソースをローカルの Git 履歴から一時領域に取り出し、同じ SDK でビルドします。旧版・改善版・PostgreSQL に同じ 1,000 行を 100 回ずつ、実行順を循環させて追加します。新規の専用クラスタを使い、全行を照合します。`--sdk` 付きの実行で `out/append-series.jsonl` を上書きします。引数を省略すると既存の測定値を再集計します。集計結果は `out/append-series.csv` に保存します。測定どうしやビルドを同時に実行しないでください。

[公開中の強制終了試験](tests/concurrency/check_publication.py)は別ディレクトリで専用の実行ファイルを作ります。通常ビルドには強制終了用の処理を含めていません。

### kv-bulk の使い方

専用ディレクトリで `out/release/kv-bulk` を絶対パスで起動します。保存先は確定位置を記録する `tree.nxb` と、行と索引が入った `nodes.<16桁の16進数>` の組です。移動・複製するときは書き手を停止し、両方を含めてください。入出力は `bytea` 2 列のバイナリ COPY で、フラグと拡張長は 0、NULL は不可です。`load`・`replace` の各形式と `append` は重複のないキーのバイト昇順です。キー 1〜256 B、値 0〜65,536 B を使います。1 回の入力は終端と EOF まで読みます。

| コマンド | 動作 |
|---|---|
| `load` | 標準入力から新規作成します。既存の木がある場合は拒否します。 |
| `load-split` | 本文を個別に保存し、キーと本文の参照を持つ多段索引を新規作成します。 |
| `load-reuse` | 本文分離と旧版の自動回収を使う形式 3 で新規作成します。 |
| `replace` | 既存の木を標準入力の全行で置き換えます。空の入力表での置換も可能です。 |
| `replace-split` | 標準入力の全行で、本文を分離した木に置き換えます。 |
| `replace-reuse` | 標準入力の全行から形式 3 で再構築します。 |
| `append` | 既存の最大キーより大きい行だけを標準入力から追加します。現在の行を維持し、新しい右端と根を保存します。 |
| `insert` | 任意の位置に新しいキーと値を挿入します。既存キーが含まれていれば全体を拒否します。 |
| `update` | 指定した既存キーの値を変更します。主キーは変えません。存在しないキーがあれば全体を拒否します。 |
| `delete` | 指定した既存キーを削除します。COPY の第 2 列は空のバイト列です。存在しないキーがあれば全体を拒否します。 |
| `scan` | 全行をキー順に標準出力へ返し、全ノードを検査します。 |
| `select` | 標準入力の 2 列を下限・上限のキーとして両端を含めて検索します。同値で点検索します。各結果を入力順に連結し、重複範囲は繰り返し出力します。 |

旧版の単一ファイルはそのまま読めます。旧版への最初の追加・部分変更だけ APFS のファイル複製で新形式に移行します。旧版のプログラムは新形式を読めません。データファイルを縮小するには、書き手を停止し、`scan` の成功と出力を確認した後にその出力で `replace`（本文同居）、`replace-split`（本文分離）、`replace-reuse`（本文分離と自動回収）のいずれかを実行します。置換前後のデータが同時に収まる空き容量が必要です。

標準エラーの成功時の JSON に経過時間（ns）、行数、段数、葉数、総ノード数、確定した長さ（`bytes` は `head_bytes` を含む）、読込回数・バイト数を返します。読込量はノード、分離した本文、末尾の管理情報に対する論理要求の合計です。連続した本文の先読み分は含めません。形式 3 の管理情報 52 B は読み込みに含めます。公開ファイルの先頭 32 B と空き一覧は含めません。出力途中の破損も検出するため、終了値 0 の場合だけ結果を使ってください。1 は使い方、2 は不正なデータ、5 はキー順違反または重複、6 は段数または変更入力の上限超過、7 は入出力などの失敗、8 は公開結果が不確定、9 は書き手競合、10 は新規作成先の衝突、11 は更新・削除対象の欠落を表します。8 の場合は再度開いて内容を照合してください。強制停止後に未確定の末尾が残っても、次の追加時に確定位置まで切り戻します。強制停止で孤立する `.bulk.*` や古い `nodes.*` の自動回収は未実装です。

### 任意位置の挿入・更新・削除

`insert`・`update`・`delete` は 1 回に同じ操作を 1〜65,536 件受け付け、まとめて 1 回だけ同期確定します。キーの入力順は任意で、同じキーの重複は不可です。各行の長さを含む COPY の行部分の合計は 64 MiB までです。キーと値の長さは上の表と同じです。キー順を維持した大量取込には従来の `load`・`append` が使えます。

#### 多段索引の変更は操作ごとに分けます（VSA）

[入口](src/cli/commands.nx)で操作を選びます。通常の変更と WAL 再生は同じ操作実装を使います。入力の検査・整列、木の探索・変更、書き戻しの延長判定を操作別に保ちます。性能改善は対象のディレクトリ内で行い、別の操作への適用は個別に測定して判断します。

| 操作 | 入力 | 木の変更 | 世代延長 |
|---|---|---|---|
| 挿入 | [検査と整列](src/engine/insert/insert-batch.nx) | [重複拒否と葉の分割](src/engine/insert/insert-tree.nx) | [挿入の判定](src/engine/insert/writeback.h) |
| 更新 | [検査と整列](src/engine/update/update-batch.nx) | [既存値の置換](src/engine/update/update-tree.nx) | [更新の判定](src/engine/update/writeback.h) |
| 削除 | [検査と整列](src/engine/delete/delete-batch.nx) | [既存値の除去](src/engine/delete/delete-tree.nx) | [削除の判定](src/engine/delete/writeback.h) |

ページの読み書き、空き管理、WAL の同期・公開・復旧と容量上限は共有します。共有部を変更する場合は、3 操作ごとに正しさ、p99、最大値、保存完了までの時間を確認します。[独立性の試験](tests/regression/check_slices.py)では、診断ビルドで更新の延長だけを無効にし、挿入と削除で延長できることを確かめます。[試験結果と限界](../naxus-docs/development/dbms/slices.md)も参照してください。

入力のバイト列を保持したまま行位置だけを整列します。多段索引の部分変更では近いキーへの変更をまとめ、対象の葉と上位の経路を新規に保存します。完全に空の葉は取り除きます。疎な葉の結合は未実装です。旧版の自動回収は `load-reuse`・`replace-reuse` で作成した木が対象です。

```sh
python3 -B -m tools.build.build .work/sdk
python3 -B -m tests.integration.check_edits
python3 -B -m tests.concurrency.check_publication .work/sdk
python3 -Bu -m benchmarks.workloads.compare_edits --smoke
python3 -Bu -m benchmarks.workloads.compare_edits
python3 -B -m tools.reporting.report_edits
python3 -B -m tools.reporting.report_edits --split
```

[変更試験](tests/integration/check_edits.py)は Debug・Release で参照モデルと照合します。[比較](benchmarks/workloads/compare_edits.py)は前節と同じ環境で実行します。1 件ずつの確定、分散した 1,000 件、集中した 1,000 件の一括確定を比較します。予備試験は `out/edits-smoke.jsonl`、本試験は `out/edits.jsonl` に上書きします。[集計](tools/reporting/report_edits.py)は件数・実行順・主キー索引の利用などを検査し、CSV を出力します。`--split` で 2 巡の測定値を分けます。[結果と制約](../naxus-docs/development/dbms/edits.md)を参照してください。

### 分散書き込みと本文分離

[本文を分離する試作](../naxus-docs/adr/dbms/0012-split-values.md)では、`load-split`・`replace-split` で本文を先に書き、キーと参照を一時ファイルに退避してから索引を構築します。一時領域に各キーの長さと 22 B の合計に終端 2 B を加えた空きが必要です。初期の葉は最大 48 行で、部分変更で最大 128 行まで使います。16 KiB の上限が先に来た場合はその手前で分割します。

`append`・`insert`・`update`・`delete`・`scan`・`select` は確定済みの形式を自動で判別します。既存の木は自動変換しません。分離形式の値は個別の CRC32 付きで、変更する経路上の他の本文を読み直さずに済みます。点検索・範囲検索では返す値を検査し、すべての現行データを検査する場合は `scan` を使います。形式 1・2 で過去の本文と索引を回収するには全件の再構築が必要です。

[分離形式の範囲読取](src/engine/select/tree-reader.nx)では、保存形式、値の参照上限、点検索の判定を葉ごとに行い、各行の順序と長さ、参照先、CRC32 を検査します。検査した行を既存の128 KiB の作業領域に組み立て、葉の範囲でまとめて出力します。入り切らない行の直前と、件数やキーの上限で終了するときにも出力します。点検索の待ち行列と出力順序、格納形式は維持します。[複数ページ、空値、最大長、容量境界、破損の試験](tests/recovery/check_compact.py)・[測定と再現手順](../naxus-docs/development/dbms/sql-leaf.md)

葉の出力領域に行と CRC 4バイトが収まる場合は、分離値をそこへ読み込みます。検査に通った行だけを出力に加え、CRC は含めません。空きが足りない場合は次の値を別の領域で検査してから、保留中の行を送ります。[容量境界での破損試験](tests/integration/check_bulk.py)・[集約の測定結果](../naxus-docs/development/dbms/sql-value-output.md)

サーバー SQL の v5 SELECT では、再利用する読取子が16 KiB の送信バッファを使い、走査中に接続側で行を評価します。受信済みの完全な行は、非公開の編集や未処理の行がなければその場で復号します。式のエラーが先に見えても、進行中の範囲について従来の1 MiB の境界か COPY 終端までを確認し、破損を検出した場合は部分結果を返しません。[境界・分割の試験](tests/unit/sql_range.c)と[複合障害の試験](tests/server/check_sql_query_limits.py)で確認できます。

木の走査では、[検査済みのキー長と値長](src/engine/select/tree-record.nx)を同じレコードで再利用します。葉の中では実際に訪れた直前のキーと比較し、次の葉に引き継ぐキーだけを保存します。[同じ葉と葉の境目での破損試験](tests/integration/check_bulk.py)・[公開索引の重複試験](tests/regression/check_article_index.py)

サーバー SQL の再利用する読取専用セッションでは、連続する値の先読みを原則8 KiB に制限します。1件がそれより大きい場合は必要な長さを読みます。整数の読取では、入力範囲を検査してから1・2・4・8バイトを固定幅で処理します。[未整列位置・上限の試験](tests/unit/storage_word.c)・[集約と16件範囲の測定](../naxus-docs/development/dbms/sql-words.md)

[木の走査](src/engine/select/tree-reader.nx)では、レコードの長さを確認した後、葉の列数とキー長を1回の読取りで取得します。スロットが連続する箇所では隣接する2件の位置もまとめ、最後のスロットでは4バイトだけ読みます。保存形式は変わりません。[破損の試験](tests/integration/check_bulk.py)・[集約の測定](../naxus-docs/development/dbms/sql-header.md)

組み込み SQL の永続方式では、15行ずつの範囲読取に合わせ、連続する値の先読みを通常8 KiB に制限します。1件がそれより大きい場合は必要な長さを読みます。ページごとの世代とファイルの検査、各値の CRC32 を維持します。[128列のページ境界試験](tests/embedded_sql/check_storage.py)・[集約の測定と再現手順](../naxus-docs/development/dbms/sql-cursor.md)

macOS のサーバーSQLでは、v5 の明示取引外の通常の SELECT で、スリープ中も進む mach_continuous_time を使い、5分の期限を毎行確認します。単位を取得できない場合などは従来の時計を使います。時刻補正時には以前と期限の瞬間が異なる可能性があります。サーバーSQLと組み込みSQLで、結合のない主キー範囲走査では、上下限、配置、NULL 情報と長さを検査して使用列を取り出します。NULL 情報が全て0のときも、切断を調べる行では行全体を復号してから切断の有無を調べます。[期限](tests/unit/sql_deadline.c)・[行の境界と NULL](tests/unit/sql_range.c)・[測定と制約](../naxus-docs/development/dbms/sql-read-clock.md)

サーバーSQLの読取子は、範囲の下限に対応する葉内の位置から末尾までを検査して保存します。同じ世代で開始位置が一致し、上限がその葉の最終キー以上のときにその行を再利用できます。1枚4,096バイトまでの64枚で、管理情報を含めて NX_INDEX_MIB の枠から264,216バイトを使います。0にすると索引キャッシュとともに無効になります。文ごとに世代とファイルを照合し、再利用時は葉の CRC と、開始位置を含む保存済みの行の CRC を検査します。分離値は媒体から再読しません。SQL の評価と集約は毎回実行します。[容量と破損](tests/unit/sql_leaf.c)・[範囲と失効](tests/server/check_sql_views.py)・[組み込みSQLとの照合](tests/embedded_sql/check_memory.py)・[性能と制約](../naxus-docs/development/dbms/sql-leaf-start.md)

v5 の再利用する書込子にも要求用と応答用のパイプを使います。取引中は次の要求長を待ってから本文を読み、短い応答は長さと本文をまとめて送ります。行・索引データだけを変更した正常な ROLLBACK 後は、次の世代確認に成功した場合だけ、元のカタログの完全な応答を再利用できます。取り消した変更は持ち越しません。単発の確定と移行は引き続き双方向ソケットを使います。[4件取消の検査と実測](../naxus-docs/development/dbms/sql-transaction-io.md)

通常の v5 明示取引では、同じ形の UPDATE が続くときに限り、固定中の世代から指定された主キーの元行を先に取得できます。実際の束縛結果と照合してから私有変更を適用します。更新や確定の指示は先行送信しません。[4件一括確定の適用条件と実測](../naxus-docs/development/dbms/sql-transaction-edits.md)・[取引中の通信と5操作の比較](../naxus-docs/development/dbms/sql-writer-frames.md)・[主キーの応答と3操作の比較](../naxus-docs/development/dbms/sql-point-return.md)・[取引の入力待ちと応答の検査](../naxus-docs/development/dbms/sql-point-wait.md)

通常の v5 の単独 UPDATE では、直前の確定と固定解除を確認した後、同じ形の次の要求で主キー等値の元行取得と解析を並行できます。毎回保存先と最新世代を確認し、新しい束縛と一致する応答だけを使います。編集と確定は先行しません。[単独更新の検証](../naxus-docs/development/dbms/sql-update-wait.md)・[単独更新時点の集計](../naxus-docs/development/dbms/sql-update-wait-score.csv)

通常の v5 で行と索引だけの変更を取り消す場合、固定解除を終えた通知を専用の共有領域で受け取れます。次の BEGIN は改めて最新世代を検査します。[4件取消の検証](../naxus-docs/development/dbms/sql-rollback-wait.md)・[各操作の直近の値と測定版](../naxus-docs/development/dbms/sql-rollback-wait-score.csv)

v5 の明示取引外の通常の SELECT では、読み取り用の子と要求・応答の2本のパイプで通信します。親は従来より待機時に1個、作成中に2個多く FD を使います。世代照合と固定解除は該当なしでも必要です。成功応答は上限検査時の JSON を所有者とともに送信終了まで保持します。[通信と回収](tests/unit/sql_view_pipe.c)・[上限と送信失敗](tests/unit/sql_receipt.c)・[世代切替](tests/server/check_sql_views.py)・[性能の比較](../naxus-docs/development/dbms/sql-reader-pipe.md)

サーバーSQLの木で比較する長さが8〜16バイトなら、両方の範囲を検査した後、先頭8バイトを比較し、必要な場合だけ末尾8バイトも比較します。長さが異なるキーの順序は従来どおり Naxus が決めます。[位置と長さの試験](tests/unit/storage_word.c)・[集約の測定](../naxus-docs/development/dbms/sql-preview-receive.md)

隔離実行の CLI は、接続応答と結果の受信時に送信終了を再確認します。受信待ちの終了時点で[無通信の期限](tests/unit/sql_preview_read.c)も検査します。要求の送信後に結果を受け取れなければ結果不明を返し、再接続・再送を行いません。[途中切断と分割応答の試験](tests/server/check_sql_preview.py)

組み込みKVでは、1行ずつ分離値を検査する[読込領域](src/platform/common/io.c)の先頭を32バイト境界に揃えます。値の長さと格納位置は任意です。保存形式は変わりません。[集約の変更による影響と検証](../naxus-docs/development/dbms/sql-slot-alignment.md)

[組み込みKVの範囲検索](src/embedded/database.nx)では、1行ずつ出力先の容量を確認します。これにより、1 MiBを超えた後に破損した行が続く場合も、先に発生した上限超過を通知します。[上限超過と破損が重なった場合の試験](tests/embedded/check_persistent.py)

サーバー SQL が分離した値を読む際、リトルエンディアンの AArch64 で CRC32 命令が有効なら、64バイト以下の値を[CPU 命令で検査](src/platform/common/value-crc.h)します。ほかの環境と長い値は zlib を使います。書込時の CRC32 と保存形式は共通です。[zlib との照合試験](tests/unit/value_crc.c)

```sh
python3 -Bu -m tools.profiling.edit_profile .work/sdk
python3 -B -m tools.profiling.edit_profile
python3 -Bu -m tools.profiling.edit_profile .work/sdk --replay update --run 1
python3 -Bu -m benchmarks.workloads.compare_edits --split-values --smoke
python3 -Bu -m benchmarks.workloads.compare_edits --split-values
python3 -B -m tools.reporting.report_edits --split-values
python3 -Bu -m benchmarks.workloads.compare_edits --split-values --series
python3 -B -m tools.reporting.report_edits --split-values --series
python3 -Bu -m benchmarks.workloads.compare --layouts
python3 -B -m tools.reporting.report --layouts
```

[工程別の計測](tools/profiling/edit_profile.py)は専用ビルドで分散変更と逆操作を繰り返し、`out/parts-load.csv` と `parts-load-split.csv` を作ります。引数なしで 3 規模の集計を出力します。`--replay` は `insert`・`update`・`delete` のいずれか、`--run` は 1 または 2 を指定し、1,000 万件の連続変更を同じキー順で追試します。結果は `out/replay-操作-巡.csv` に保存します。製品間の時間は通常の Release で別途測ります。比較の出力は `out/` 内の `split-edits-smoke.jsonl`、`split-edits.jsonl`、`split-edits-series.jsonl`、`layouts-comparison.jsonl` です。`--series` は同じ規模から始めて復元を挟まず 50 回、各 1,000 件を変更します。`--layouts` は同居・分離・PostgreSQL の取込、走査、点・範囲検索、末尾追加の比較です。詳しくは[測定結果と制約](../naxus-docs/development/dbms/spread.md)を参照してください。

### 旧版の自動回収と同期公開

`load-reuse` または `replace-reuse` で作った木は、更新・削除で不要になった本文と置き換えた索引を自動で空き一覧に登録します。以前の世代を読む可能性のある読み手が終了した後の書き込みで、その領域を再利用できます。使用中の世代がある場合は追記を続けます。既存のファイルを自動変換する処理はありません。ファイルを縮小するには、書き手を止め、`scan` の成功を確認してから出力を `replace-reuse` に渡します。

形式 3 の `tree.nxb` は、確定した根と空き一覧を含む可変長のファイルです。旧プログラムでは開けません。書き込み時に返す JSON の `retired` は今回の解放予定量、`reused` は空きから再確保した量、`slack` は上位ノード用に確保して空きに戻した量、`added` はデータファイルの延長量、`free_bytes` は確定時の空き容量です。単位はバイトです。`pinned` が 1 のときは読み手の保護のため再利用を見送りました。`commit_ns` は最終バッファ排出、本体同期とクローズ、公開ファイル準備と同期、改名前のディレクトリ処理、改名、改名後のディレクトリ同期の順です。再利用開始前のディレクトリ同期は取引全体の計時に含まれます。

```sh
python3 -B -m tools.build.build .work/sdk
python3 -B -m tests.regression.check_reuse
python3 -B -m tests.concurrency.check_publication .work/sdk
python3 -Bu -m tools.profiling.reuse_profile .work/sdk
python3 -Bu -m benchmarks.workloads.compare_edits --reuse --smoke
python3 -Bu -m benchmarks.workloads.compare_edits --reuse --series
python3 -B -m tools.reporting.report_edits --reuse --series
python3 -B -m tools.reporting.report_edits --reuse --series --commit
python3 -B -m tools.reporting.report_edits --reuse --series --commit --split
python3 -Bu -m benchmarks.workloads.compare_edits --reuse
python3 -B -m tools.reporting.report_edits --reuse
python3 -B -m tools.reporting.report_edits --reuse --slow
```

[領域の独立検査](tests/regression/check_reuse.py)では、現行の本文・索引と空き一覧を突き合わせます。[空きの長さによる比較](tools/profiling/reuse_profile.py)は自動回収版の確保条件だけを変更した一時ビルドを用意し、連続更新の結果を `out/reuse-threshold.csv` に出力します。`--reuse` の比較は従来の本文分離形式、自動回収形式、PostgreSQL の 3 者です。`out/` の `reuse-edits-smoke.jsonl`、`reuse-edits-series.jsonl`、`reuse-edits.jsonl` を順に作成します。[設計案](../naxus-docs/adr/dbms/0013-reuse.md)と[試験結果](../naxus-docs/development/dbms/reuse.md)を参照してください。

### 1,000 万件の連続挿入で遅延箇所を調べる

[前回遅れた連続挿入の追試](../naxus-docs/development/dbms/latency.md)は、1,000 件ずつ 50 回、前回と同じ位置に挿入します。[通常版の再実行](research/storage/replay_insert.py)と、個々の工程に時計を追加する[診断用ビルド](research/storage/latency_probe.py)、[PostgreSQL の WAL とチェックポイント計測](research/wal/wal_probe.py)を分けました。診断ビルドだけで有効な `NX_LATENCY_APPEND` は、空き一覧を保持しながら再利用だけを停止します。同期はすべての条件で有効です。

```sh
python3 -B -m tools.build.build .work/sdk
python3 -Bu -m research.wal.wal_probe --smoke
python3 -Bu -m research.wal.wal_probe
python3 -Bu -m research.storage.latency_probe .work/sdk --smoke
python3 -B -m tools.reporting.report_latency --smoke
python3 -Bu -m research.storage.latency_probe .work/sdk
python3 -B -m tools.reporting.report_latency
python3 -Bu -m research.storage.replay_insert
python3 -Bu -m tools.profiling.latency_history .work/sdk
python3 -B -m tools.profiling.latency_history
```

専用の一時クラスタを使用します。macOS の `disk0` 全体の読み書きも計時の外で取得します。並行書込の条件では、一時ファイルに 32 MiB を 50 回書いて毎回同期します。[全順序の追試](tools/profiling/latency_history.py)は、SDK を指定すると 10 万件から全 54 系列を測定し、省略すると集計のみ行います。実測値と集計は `out/latency-*` に保存します。通常の比較やビルドを並行させないでください。

### 多段索引の WAL と並行書き戻し

[比較結果と再実行手順](../naxus-docs/development/dbms/tree-wal.md)・[設計案](../naxus-docs/adr/dbms/0017-tree-wal.md)

`kv-bulk wal` は専用の `load-split` 形式の表を 1 プロセスで占有します。実験用ディレクトリに限って使用してください。初回起動後の `wal.d`、`tree.nxb` と `nodes.*` は一組です。`wal.d` の存在する表を従来の CLI で開くと 9 を返します。自動回収形式、同時書き込み、電源断、実装版をまたぐ再生は検証範囲外です。

- 標準入力に 1 バイトの数値で命令を渡します。3 は全件、4 は範囲検索、6・7・8 は挿入・更新・削除、9 は書き戻し完了待ちです。4 と 6〜8 は作業ディレクトリの `batch` に通常のバイナリ COPY を用意し、完了まで変更しません。EOF で開始済みの作業を待って終了します。残りの確定取引は再起動時に再生します。
- 起動・命令完了・書き戻し結果を標準エラーの JSON 行で返します。命令への応答は `mode` で識別します。検索結果は標準出力のバイナリ COPY です。途中エラーでは終了コードと正常応答の有無を確認し、未完の検索出力は破棄します。
- [Naxus の処理](src/cli/commands.nx)は通常更新と復旧の両方で同じキー検査、木の更新、分割を実行します。[ファイル処理](src/engine/wal/tree-wal.h)は取引の入力を同期し、変更した本文とノードを 2 世代で保持します。追記またはログが 32 MiB に達した世代を保存します。各追記領域の上限は 128 MiB です。

```sh
py=.work/layout312/bin/python
mkdir -p out/reports
"$py" -B -m tools.build.build .work/sdk
"$py" -B -m tests.recovery.check_tree_wal .work/sdk
"$py" -B -m benchmarks.workloads.compare_tree_wal
"$py" -B -m research.wal.burst_tree_wal
"$py" -B -m tools.reporting.report_tree_wal out out/reports
"$py" -B -m research.wal.tree_pg_control out/reports
"$py" -B -m tools.profiling.trace_flush .work/sdk
"$py" -B -m tools.profiling.trace_flush --report out/reports
"$py" -B -m research.wal.burst_tree_wal --warm-index --sizes 10000000
"$py" -B -m tools.reporting.report_prefetch out out/reports
"$py" -B -m research.wal.tree_wal_control out/reports
```

[3 方式の比較](benchmarks/workloads/compare_tree_wal.py)は規模ごとに異なる順序で 2 巡し、取引ごとに全変更キーを読み返します。[連続試験](research/wal/burst_tree_wal.py)は途中の検算を除いて WAL 版だけを測り、再起動後に全行を検査します。[集計](tools/reporting/report_tree_wal.py)は両方の 3 規模が必要です。追加の `--warm-index` は、初期の索引領域を先に読み、[先読み時間を含む比較](tools/reporting/report_prefetch.py)に使います。[PostgreSQL 単独の対照試験](research/wal/tree_pg_control.py)は 1,000 万件の 2 巡の設定を比較時の JSON と照合します。[WAL 単独の対照試験](research/wal/tree_wal_control.py)も同じく変更のたびに対象キーを検算します。[自動回収版の診断](tools/profiling/trace_flush.py)は最後の書き込みを 4 工程に分けて `out/flush.csv` に出力します。

### 多段索引の WAL と旧版の自動回収

[再比較と判定](../naxus-docs/development/dbms/managed-wal.md)・[復旧と再利用の設計](../naxus-docs/adr/dbms/0018-managed-wal.md)

専用ディレクトリで `kv-bulk load-reuse` により作った木に `kv-bulk wal-reuse` を使います。上の `wal` と同じバイナリ命令です。既存の読み手がデータファイルを保持している場合は 9 で終了します。開始後は `wal.d`、`tree.nxb`、`nodes.*` を一組で扱い、同じ実装で再開してください。9 の正常応答で直前までの書き戻しを確認できます。旧形式への変換や複数の所有者を想定していません。

- [世代ごとの配置と索引キャッシュ](src/engine/wal/wal-pages.h)と[書き戻し・復旧](src/engine/wal/tree-wal.h)を参照してください。空きの予約をメモリで行い、先行世代の公開が終わってから次の世代をディスクに書きます。上位ノードは 4 段以上の木で 9 件以上を変更するときに 64 KiB ごとにまとめます。
- 両 WAL コマンドで `NX_WAL_CHUNK_KIB` は分割上限（既定 512、1〜131072）、`NX_WAL_MIB_S` は書き戻しの目標速度（既定 2048、0〜65536、0 で待機なし）、`NX_INDEX_MIB` は索引キャッシュの上限（既定 64、0〜512、0 で無効）です。キャッシュの予算に管理タグを含めます。書き込み用の 128 MiB × 2、空き一覧などは別枠です。取引ごとの WAL 同期は速度制御の対象外です。
- [正しさの試験](tests/integration/check_managed.py)では上限・追い出し・再利用・再起動を、[強制終了試験](tests/recovery/check_tree_wal.py)では両形式の公開境界などを検査します。[比較](benchmarks/workloads/managed_probe.py)は各方式を別々に 2 巡します。[旧版ビルド](benchmarks/workloads/managed_native.py)には `741daad` のローカル履歴が必要です。旧版の実測にはそのバイナリを使います。

```sh
py=.work/layout312/bin/python
mkdir -p out/reports
"$py" -B -m tools.build.build .work/sdk
"$py" -B -m tests.integration.check_managed
"$py" -B -m tests.recovery.check_tree_wal .work/sdk
"$py" -B -m benchmarks.workloads.managed_native .work/sdk
for engine in pg prior managed; do
  "$py" -B -m benchmarks.workloads.managed_probe "$engine"
done
for engine in uncached unpaced whole burst; do
  "$py" -B -m benchmarks.workloads.managed_probe "$engine" --sizes 10000000
done
"$py" -B -m tools.reporting.report_managed out/managed-wal out/reports
for engine in pg nx; do
  "$py" -B -m benchmarks.workloads.managed_reads "$engine" out/managed-wal
done
"$py" -B -m benchmarks.workloads.managed_reads report out/managed-wal --dest out/reports
```

### 世代内の旧版再利用、表の詰め直しと並行読み取り

[3 規模での検証・詳細な再実行手順](../naxus-docs/development/dbms/compact-wal.md)・[保存と公開の提案](../naxus-docs/adr/dbms/0019-compact-wal.md)

- `kv-bulk wal-compact` は前節と同じ専用表・バイナリ命令を使います。編集中の世代で不要になった 16 KiB 以下、256 B 単位の領域を同じ長さのデータで再利用します。未反映の WAL 形式は `NWR4` です。`wal-reuse` の `NWR3` と互換性がないため、未反映ログがある表は作成したコマンドで開いてください。空きの再利用だけでは本体ファイルの長さは縮みません。
- `NX_INDEX_MIB` の総予算を 2 / 4 / 8 KiB の枠に配分します。保存済みの表で単一キーの照会が続くと、[本文を最大 4 系列で読む処理](src/engine/wal/wal-points.h)を使います。`NX_POINT_PARALLEL=0` で従来の読み出しに切り替えます。`NX_WAL_SERIAL=1` は書き戻し開始のたびに終了を待つ診断設定です。通常は 0 です。
- [表の詰め直し](research/storage/compact_tree.py)は専用の試験表に対する明示的な保守操作です。`wal-compact` を終了してから `.work/layout312/bin/python -B -m research.storage.compact_tree 表ディレクトリ` を実行します。ログを反映し、表全体を新しい本体に再構築して公開し、旧本体を削除します。新旧の本体と構築用の一時領域が必要です。途中に別の変更があると公開を拒否します。中断後に残った一時ファイルの自動清掃は未実装です。
- [比較と再起動照合](research/storage/compact_probe.py)は旧版 `e84ecb4` をローカル履歴からビルドします。[複製後の検索](research/storage/cold_points.py)は APFS の `clonefile` を必要とします。[同期の単独試験](research/wal/sync_window.py)は一時ファイルだけに書き込みます。[集計](tools/reporting/report_compact.py)は `out/compact` を入力とします。生ログはコミットしません。

```sh
py=.work/layout312/bin/python
"$py" -B -m tools.build.build .work/sdk
"$py" -B -m tests.recovery.check_tree_wal .work/sdk
"$py" -B -m tests.integration.check_managed
"$py" -B -m tests.recovery.check_compact
```

### 連続更新中の世代延長

`kv-bulk wal-elastic` は `load-reuse` の表を使い、先行世代の書き戻し中だけ次の世代を延長します。取引ごとに WAL を同期し、変更バッファ 2 個の合計上限は 384 MiB です。未反映の WAL は `NWR5` です。別方式への変更や `compact_tree.py` での保守の前に、同じ方式で命令 9 の正常終了を確認してプロセスを終了してください。

[比較と再実行手順](../naxus-docs/development/dbms/elastic-wal.md)・[世代境界と再生](../naxus-docs/adr/dbms/0020-elastic-wal.md)・[通常測定](research/wal/elastic_probe.py)・[書き戻しを遅らせる対照試験](research/wal/elastic_stall.py)

### 連続挿入の入力と書き込み

- [挿入処理](src/engine/insert/insert-tree.nx)は葉の連続範囲をまとめてコピーし、[位置表を一括補正](src/engine/storage/offsets.h)します。挿入時の WAL はヘッダーと本文をまとめて書き、取引ごとに同期します。
- `wal-elastic` の挿入は [batch の読み取り専用マップ](src/engine/insert/input.h)から専用領域にコピーします。命令を送る前に入力を完成させ、応答までは同じファイルを変更・切り詰めないでください。マップの途中で切り詰めるとプロセスが異常終了するおそれがあります。更新・削除は従来の pread を使います。
- [比較と再実行手順](../naxus-docs/development/dbms/ingest.md)の `baseline` は 6243fed に[同じ計時](research/storage/ingest-timing.patch)を加えた比較元と、pread を使う中間版を作ります。[再生試験](tests/regression/check_ingest.py)は baseline と現行版の両方が必要です。

### 更新の葉と WAL 追記

[更新の実装](src/engine/update/update-tree.nx)は回収可能な表の葉をコピーし、変更する行の参照を置換します。[更新専用の入出力](src/engine/update/io.h)では `wal-elastic` で入力を読み取り専用マップからコピーし、WAL ヘッダーと本文を一括追記して取引ごとに同期します。挿入と同じく応答まで batch を変更・切り詰めないでください。マップ中の切り詰めは異常終了の原因になります。

[実測と手順](../naxus-docs/development/dbms/update.md)・[測定コード](research/storage/update_probe.py)・[保存結果の照合](tests/regression/check_update_state.py)・[新旧の WAL 再生](tests/regression/check_update.py)。比較元は 6243fed と a3d45ef です。先に `tools/build/build.py .work/sdk` と `research/storage/update_probe.py controls` を実行します。

## 削除の WAL と事前確保

wal-elastic の削除は [専用の追記処理](src/engine/delete/io.h) でヘッダーと本文を一緒に書きます。同期は取引ごとに行います。macOS の [物理領域の事前確保](src/engine/wal/wal-reserve.h) は既定で無効です。`NX_WAL_RESERVE_MIB=8` で空の WAL 1 本につき 8 MiB を要求します。指定範囲は 0〜32 です。

[実測と手順](../naxus-docs/development/dbms/reserve.md)・[3 条件の比較](research/storage/reserve_probe.py)・[再生と異常停止](tests/regression/check_reserve.py)・[共通の入出力処理を使った比較](research/io-probe/measure.py)。旧版のビルドには 0b93e04 の履歴が必要です。

## macOS と Ubuntu Server での比較

[両環境の実測と比較条件](../naxus-docs/development/dbms/platform.md)・[Ubuntu VM の操作](tools/build/ubuntu-vm.sh)・[Linux ビルド](tools/build/linux-build.sh)・[測定と集計](benchmarks/workloads/platform_probe.py)。

対象は統合エンジンの多段索引と wal-elastic です。Apple Silicon Mac 上の SDK で Naxus の LLVM IR を生成し、同じ SDK のランタイムの C ソースとともに Ubuntu Server 24.04 arm64 へ転送します。Ubuntu の Clang が Linux 用の ELF を生成します。Mac 用の実行ファイル、コンパイラ本体、SSH 秘密鍵は転送しません。

事前に Homebrew の QEMU、.work/sdk、.work/layout312、Mac 側の PostgreSQL 19.0 を用意します。リポジトリ直下から実行します。新規作成時のみ create と setup を使います。作成済みの VM では start から始め、setup を省きます。SSH は localhost の 22429 番だけで受け付けます。ディスクと鍵を置く .work/ubuntu は Git の対象外です。元イメージは差分ディスクの参照先なので VM と一緒に保持します。

```sh
sh tools/build/ubuntu-vm.sh create
sh tools/build/ubuntu-vm.sh start
sh tools/build/ubuntu-vm.sh setup
sh tools/build/ubuntu-vm.sh build
sh tools/build/ubuntu-vm.sh test
sh tools/build/ubuntu-vm.sh measure
sh tools/build/ubuntu-vm.sh stop
.work/layout312/bin/python -B -m benchmarks.workloads.platform_probe measure
.work/layout312/bin/python -B -m benchmarks.workloads.platform_probe report
```

生の測定値は out/platform、CSV は out/reports に保存します。同名の結果は更新されます。Ubuntu で直接操作するときは `sh tools/build/ubuntu-vm.sh ssh` を使い、ゲストで `export PATH="$HOME/pg19/bin:$PATH"` を実行します。VM は 4 vCPU、8 GiB、最大 64 GiB の仮想ディスクを使用します。ホストの空き領域には余裕を持たせてください。測定後、停止中に `sh tools/build/ubuntu-vm.sh trim` を実行すると、空き領域の通知を有効にして一度起動し、ゲストの fstrim が終了したら停止します。

## WAL と書き戻しの同期

[両 OS の比較と連続試験](../naxus-docs/development/dbms/sync.md)・[短期比較](research/wal/sync_probe.py)・[長時間試験](research/wal/sync_soak.py)・[集計](tools/reporting/report_sync.py)。

wal-elastic の `NX_WAL_SYNC_POLICY` は 0 で従来の並行同期、1 で fsync の相互排他、2 でさらに Linux の挿入が世代を切り替えたときにデータを先に書き戻します。既定値は 0 です。Mac では 1 と 2 の同期方法は同じです。Linux 限定の 3 は挿入の世代を 4 MiB 書き込むごとに先行書き出しを行います。4 ではさらに 4 MiB ごとの所要時間に 384 MiB/s 相当の下限を設けます。いずれも応答前の WAL 同期を維持します。

前節の VM を作成済みで停止している状態から、次の順に実行します。試験の途中で止まった場合は、同じ実行ファイル・設定・測定条件のときだけ `--resume` で完了した試行を再利用できます。両試験とも同名の生データを更新します。

```sh
sh tools/build/ubuntu-vm.sh start
sh tools/build/ubuntu-vm.sh build
sh tools/build/ubuntu-vm.sh ssh 'cd dbms && export PATH="$HOME/pg19/bin:$PATH" && python3 -Bu -m research.wal.sync_probe && python3 -Bu -m research.wal.sync_soak --variants ordered pg'
sh tools/build/ubuntu-vm.sh ssh 'cd dbms && NX_WAL_SYNC_POLICY=2 python3 -B -m tests.integration.check_linux'
sh tools/build/ubuntu-vm.sh stop
sh tools/build/ubuntu-vm.sh trim
sh tools/build/ubuntu-vm.sh start
sh tools/build/ubuntu-vm.sh ssh 'cd dbms && NX_WAL_SYNC_POLICY=3 python3 -B -m tests.integration.check_linux && python3 -Bu -m research.wal.sync_probe --groups && python3 -Bu -m research.wal.sync_soak --variants base groups'
sh tools/build/ubuntu-vm.sh stop
sh tools/build/ubuntu-vm.sh trim
sh tools/build/ubuntu-vm.sh start
sh tools/build/ubuntu-vm.sh ssh 'cd dbms && NX_WAL_SYNC_POLICY=4 python3 -B -m tests.integration.check_linux && python3 -Bu -m research.wal.sync_soak --variants paced --sizes 10000000 && python3 -Bu -m research.wal.sync_probe --paced && python3 -Bu -m research.wal.sync_soak --variants paced --sizes 100000 1000000'
sh tools/build/ubuntu-vm.sh stop
sh tools/build/ubuntu-vm.sh trim
sh tools/build/ubuntu-vm.sh start
sh tools/build/ubuntu-vm.sh ssh 'cd dbms && python3 -Bu -m research.wal.sync_soak --repeat'
sh tools/build/ubuntu-vm.sh ssh 'cd dbms && tar cf - out/sync/Linux-*.json out/sync/repeat/Linux-*.json' | tar xf -
sh tools/build/ubuntu-vm.sh stop
sh tools/build/ubuntu-vm.sh trim
py=.work/layout312/bin/python
"$py" -Bu -m research.wal.sync_probe
"$py" -Bu -m research.wal.sync_soak
NX_WAL_SYNC_POLICY=2 NX_WAL_RESERVE_MIB=8 "$py" -B -m tests.recovery.check_tree_wal .work/sdk
"$py" -B -m tools.reporting.report_sync
```

## DBMS 性能比較基盤

リポジトリ直下で `sh benchmarks/lab.sh all` を実行すると、更新、再起動後の照合、集計、DB 内部時間の測定を行い、JSON と Markdown を `benchmarks/out/` に保存します。測定用の依存は `benchmarks/` にまとめ、技術調査用の `research/probes/` と分けています。

[Docker での再実行手順](benchmarks/README.md)に従い、PostgreSQL、MySQL、Oracle AI Database Free で同じ記事 10 万件を検証できます。2026-12-23 に各製品で 2 回、2 接続の更新競合、ロールバック、古い版による更新の拒否を確認し、正常停止と再起動の後に全行・全列が期待値と一致しました。

[集計比較](benchmarks/README.md#5-製品の集計比較)では ClickHouse と DuckDB を加え、5 製品で同じ記事の範囲集計、公開状態別の集計、点数別の GROUP BY を実行できます。

[規模別の集計比較](benchmarks/README.md#規模別の集計比較)では 10 万件、100 万件、1,000 万件の専用表を作り、同じ 4 種類の集計の通常応答と DB 内部時間を測ります。通常の `all` とは別に実行します。1,000 万件の検証には数十 GiB の空き容量を使います。

[結合・並行更新・本文検索の比較](benchmarks/README.md#結合並行更新本文検索の比較)では、結合前に集計する効果、複数接続で更新先を分ける効果、同じ長さの本文で重複が減ったときの検索時間を調べます。

[混合負荷と書き込み量の比較](benchmarks/README.md#混合負荷と書き込み量の比較)では、本文の置き場所と読み書きの割合を変えます。別の試験で PostgreSQL、MySQL InnoDB、RocksDB の更新を 1 件ずつ、または 64 件ずつ同期確定し、検索時間と書き込み量を測ります。

## 入出力試験

macOS arm64、Python 3、Xcode Command Line Tools と Naxus 製開発 SDK を使用します。リポジトリ直下で SDK のルートを指定します。

```sh
python3 -B research/probes/io/check.py .work/sdk
```

別の環境では `.work/sdk` を開発 SDK のパスに置き換えてください。SDK は Git 管理外です。作成方法は隣の [ワークスペース手順](../naxus/README.ja.md#naxus-製開発版のワークスペース) を参照してください。

[試験プログラム](research/probes/io/src/main.nx)は `@naxus/io` で入力を新規ファイルへコピーします。[実行スクリプト](research/probes/io/check.py)が SDK の確認、型検査、Debug・Release ビルドを行い、各入力を個別の一時ディレクトリで検証します。0、1、4095、4096、4097、12289 バイトの全件で終了コードとバイト列の一致を確認します。4096 は現在の読込バッファの長さです。DB のページサイズは未定です。

## 保存形式の比較試験

Python 3.9 以降を使用します。次の順で実行してください。

```sh
python3 -B research/probes/layout/check.py .work/sdk
python3 -B research/probes/layout/space.py
```

[check.py](research/probes/layout/check.py) が同じ入力から連続形式と 4・8・16 KiB のページ形式を生成します。Native のコピー処理で新規保存し、別プロセスの [Naxus 検証プログラム](research/probes/layout/src/main.nx) が全件を復元して、元のキーと値から別形式で作った期待値と照合します。終了コード 2 は構造不正、3 は期待値との不一致です。値の 1 バイトだけを変えた例は、両形式とも期待値との照合で初めて検出できます。

[space.py](research/probes/layout/space.py) は初期配置の空き領域を変え、1 件の更新が他のページに影響せず収まるかを調べます。先に生成した Debug・Release の両方を使います。ファイル長と再配置による差分を調べる試験です。実機の部分書込量や DBMS の処理速度は測定しません。

## PostgreSQL のバイナリ COPY を使った復号試験

[Naxus Native の検証プログラム](research/probes/decode/src/main.nx)で、同じ入力から数値 2 列だけを復元する場合、本文の位置と長さも保持する場合、本文を独立した領域にコピーする場合を比較します。M29.1.2 に向けた小規模な試験です。製品の保存形式は未決定です。

macOS arm64、Python 3.9 以降、開発 SDK を使います。リポジトリ直下で以下を実行します。既存の PostgreSQL 比較環境がある場合は、実サーバーとの照合を先に実行できます。

```sh
(
    set -eu
    pg_compose() {
        docker compose --env-file benchmarks/out/lab.env -f benchmarks/docker/compose.yaml "$@"
    }
    pg_compose up -d pg
    trap 'pg_compose stop pg' EXIT
    until pg_compose exec -T pg pg_isready -U postgres -d lab; do sleep 1; done
    python3 -B research/probes/decode/check.py .work/sdk --postgres
)
```

[試験スクリプト](research/probes/decode/check.py)はオプションを付けずに実行すると Docker を使いません。`--postgres` では、専用の PostgreSQL で定数の SELECT から 3 列と 2 列の COPY を生成します。表の作成・更新は行いません。いずれも Debug・Release で既知の入力、往復変換、数値列の抽出、途中切断や長さの異常を確認します。

```sh
python3 -B research/probes/decode/check.py .work/sdk --bench
python3 -B research/probes/decode/report.py RUN_ID
```

`--bench` は正しさの検査後、Release で 2 試行の実行時間と別走行のピーク RSS を記録します。RUN_ID は各試行の最後に出る共通の数値です。[集計スクリプト](research/probes/decode/report.py)は `research/probes/decode/out/` の `samples-RUN_ID-1.csv`、`samples-RUN_ID-2.csv` と同じ番号の `rss` ファイルを検査し、集計表を出力します。

試験範囲はヘッダー拡張・フラグ・NULL を含まない `(int4, int4, bytea)` の 4,096 バイト以内です。出力先のバイト列を入力と独立に照合します。復号ループの計測には構造検査と数値列の検算を含め、プロセス起動、ファイル入出力、再符号化は含めません。入力全体がメモリにあり、圧縮、文字列解析、永続化は扱いません。

## 1,000 万件までの Native 復号試験

macOS arm64 で同じ開発 SDK を使います。Docker は不要です。`--bench` を省くと Debug・Release の検算だけを実行します。実測では最大で約 3.2 GiB の常駐メモリを使いました。

```sh
python3 -B research/probes/decode-scale/check.py .work/sdk --bench
python3 -B research/probes/decode-scale/report.py
```

[Native 側](research/probes/decode-scale/src/main.nx)で 128 バイトの行を 10 万、100 万、1,000 万件生成します。前節と同じ列型で本文は 106 バイトです。行の境界を一定にし、ストリームのヘッダーと終端を省いています。数値だけを取り出す場合、本文の位置も保持する場合、本文までコピーする場合で、順次と無作為の全件走査を比べます。出力領域は 256 行ごとに再利用します。

[実行手順](research/probes/decode-scale/check.py)では入力の代表例を Python の `struct.pack` と照合し、65,537 件で長さの破損、範囲外の行、再利用後の古い参照を検査します。Release の全件照合と予熱を済ませ、疑似端末に届く開始・終了の出力間を計時します。別起動で `/usr/bin/time -l` の最大 RSS を記録します。`research/probes/decode-scale/out/` の `samples.csv` と `memory.csv` は再測定時に上書きします。[再集計](research/probes/decode-scale/report.py)では 216 件の時間と 9 件のメモリ測定に欠落や重複がないことを確認します。リストの拡張回数は SDK の容量規則からの推計です。

## 行検索と列走査の比較

```sh
python3 -B research/probes/search/check.py .work/sdk
```

[Native 試験](research/probes/search/src/main.nx)は同じ整数 8 列の表を行順、列順、128 行ごとの列順にメモリ上に配置します。主キーの逐次検索・二分探索、位置が既知の行の取得、単一列集計、条件付き集計、全列走査を区別します。[実行スクリプト](research/probes/search/check.py)で独立した期待値と照合し、Release の計測結果を `research/probes/search/out/samples.csv` に出力します。起動とデータ生成は計測から除外します。ファイルからの検索や索引の性能は未測定です。

## テーブルごとに行指向と列指向を選ぶ試験

[Native の検証用コード](research/probes/table/src/main.nx)は、作成時に一つの形式を指定し、再度開く際にファイルのヘッダーから読み取ります。[測定結果と採用条件](../naxus-docs/development/dbms/table-layout.md)を参照してください。固定長の数値 8 列に対して、本文なしと 512 バイトの本文ありを比較します。専用の試験ファイルを使い、既存の `kv-bulk` の形式は変えません。

macOS arm64、検証済みの SDK、Python 3.12、`pg_config` が PostgreSQL 19 を指す環境を使います。DuckDB は前回の比較と同じ版です。2 番目の試験は一時ディレクトリに PostgreSQL の専用クラスタと各表を作り、終了時に破棄します。PostgreSQL は共有メモリとローカルの Unix ソケットを使います。大きい表の作成と WAL のため、開始時に数十 GB の空き容量を確保してください。

```sh
python3.12 -m venv .work/layout312
.work/layout312/bin/python -m pip install duckdb==2.0.1
.work/layout312/bin/python -B research/probes/table/check.py .work/sdk
.work/layout312/bin/python -B research/probes/table/compare.py --repeats 16 --out research/probes/table/out/series1
.work/layout312/bin/python -B research/probes/table/report.py research/probes/table/out/series1 > research/probes/table/out/table-layout.csv
```

- [check.py](research/probes/table/check.py) は Debug と Release の両方で全件検査、キーの境界、繰り返し更新、再読込、破損時の拒否を確認します。ファイル内の固定長データと整列済みキーを [C の入出力層](research/probes/table/io.c)でメモリにマップします。基本試験の位置計算、検索、集計、更新は Native Naxus で行います。後述の WAL 改善版では範囲内の点数合計を C 側でまとめて処理します。
- [compare.py](research/probes/table/compare.py) は 10 万・100 万・1,000 万件の各条件で実行順を交替し、予熱を含む全計測を CSV、実行計画と容量を JSON に保存します。予備試験には `--sizes 10000 --repeats 1 --out research/probes/table/out/smoke` を使えます。
- [report.py](research/probes/table/report.py) は 3 規模、本文の有無、4 者で試行番号・入力・実行順の偏りを検査します。予熱 2 回を除き、8 の倍数の測定を集計します。更新の対象ページ数はファイル位置から計算した値です。
- Naxus の更新は一時表の直接上書きと同期までです。複数行の原子性や障害時の復旧は提供しません。SQL の計画作成や結果の変換も含まないため、既存 DB との数値は参考値です。

### 公開記事の部分索引と全件走査の比較

上の `check.py` でビルドした後に実行します。結果は[公開率 0.1% の再測定](../naxus-docs/development/dbms/public-index.md)にまとめています。

```sh
.work/layout312/bin/python -B research/probes/table/public_probe.py --repeats 24 --out research/probes/table/out/public
.work/layout312/bin/python -B research/probes/table/public_report.py research/probes/table/out/public > research/probes/table/out/public-index.csv
```

- [対象ファイル](research/probes/table/src/main.nx)のディレクトリで `table-probe index` を実行すると、保存済みの公開状態を確認し、該当する ID と点数をキー順にファイル末尾に追加して同期します。再度開くと、公開記事の集計はこの索引を使用します。従来の索引なしの表は全件走査できます。全件の合計値は保存しません。
- 索引は 1 件 8 バイト、末尾の形式・件数・検査値・版は計 16 バイトです。開くときに長さと検査値を確認します。索引作成は専用の試験ファイルに対して 1 回だけ行い、他の読者・書き手と重ねません。途中で失敗した表は試験用データから作り直してください。更新試験は ID・点数・公開状態を変えない 5 列が対象です。
- [public_probe.py](research/probes/table/public_probe.py) は前回と同じ PostgreSQL・DuckDB の索引条件と、専用索引を追加した条件を比較します。Naxus の両形式は、同じファイルから索引を使用する場合と全件を走査する場合を切り替えます。短い内部時間を測る 256 回の反復と、接続済みの状態から 1 回の結果を受け取る時間は別の試験です。予備試験は `--sizes 10000 --repeats 1 --out research/probes/table/out/index-smoke` を指定できます。
- [public_report.py](research/probes/table/public_report.py) は 3 規模・本文ありなし・各条件の 4 回の予熱と 24 の倍数の測定を検査し、試行数、得点合計、実行順、計測時間、両形式の追加バイト数を照合してから集計します。

### 公開率ごとの集計と、表・索引の同時確定

[公開率と更新の追試](../naxus-docs/development/dbms/public-changes.md)の手順です。前節と同じ SDK・仮想環境・PostgreSQL を使います。ファイルの複製は macOS の APFS を前提にしています。計測は順に実行してください。

```sh
.work/layout312/bin/python -B research/probes/table/check.py .work/sdk
.work/layout312/bin/python -B research/probes/table/check_snapshots.py .work/sdk
.work/layout312/bin/python -B research/probes/table/selectivity.py
.work/layout312/bin/python -B research/probes/table/report_changes.py rates research/probes/table/out/selectivity > research/probes/table/out/selectivity.csv
.work/layout312/bin/python -B research/probes/table/mutation_probe.py .work/sdk
.work/layout312/bin/python -B research/probes/table/report_changes.py edits research/probes/table/out/mutations > research/probes/table/out/mutations.csv
.work/layout312/bin/python -B research/probes/table/publication_cost.py .work/sdk
```

- [selectivity.py](research/probes/table/selectivity.py) は本文 512 B の表を使い、同じ巡で公開記事の全件走査と部分索引、PostgreSQL と DuckDB を比較します。公開率ごとに測定前にテストデータを作り直し、全索引項目を独立に検査します。0.1% は 1 回の集計と 256 回の反復も測ります。短い試験には `--sizes 10000 --rates 1 900 --rounds 2 --out research/probes/table/out/rates-smoke` を指定できます。
- [変更処理](research/probes/table/src/main.nx)の `edit` は、作成済みの専用表に対してのみ使います。標準入力は件数（1〜4,096 件）、その後に ID、状態、点数を空白区切りで並べ、最後に入力を閉じます。ID は昇順・重複不可、状態は 0 が非公開、1 が公開、2 が論理削除です。点数は 0〜96 で、削除時は 0 です。削除済みの行は再編集できません。
- [ファイルの確定処理](research/probes/table/publish.h)は同じ試験ディレクトリの `.table-staging` を作業用に予約し、前回の未確定ファイルを次の書き込み時に破棄します。通常の `index` や 5 列の直接更新と同時に実行しません。変更後の表は公開記事の集計と再編集のみを対象とし、全行の存在を仮定する従来の読込処理や直接更新は拒否します。
- [check_snapshots.py](research/probes/table/check_snapshots.py) は専用ビルドで 6 工程に強制終了を注入し、保持中の読み手・再読込・再更新を検査します。[mutation_probe.py](research/probes/table/mutation_probe.py) は通常ビルドで 32 件の変更を一括確定し、公開切替、点数の更新、削除を各 120 回測ります。短い試験には `--sizes 100000 --rounds 2 --out research/probes/table/out/mutation-smoke` を指定できます。[report_changes.py](research/probes/table/report_changes.py) は標準の 3 規模と試行数の結果を検査して集計します。
- [publication_cost.py](research/probes/table/publication_cost.py) は別の計測用ビルドで、3 規模で通常測定と同じ順序・同じ対象に対して Naxus の変更処理を再実行します。予熱 2 巡と測定 24 巡の結果から、試行別に `out/phase-samples-件数.csv`、各工程の平均を `out/phase-cost.csv` に出力します。

### WAL 先行同期と変更ページの並行書き戻し

[固定長表の遅延診断](../naxus-docs/development/dbms/tree-wal.md#固定長表の更新と復旧)には `wal_probe.py --trace` を使用します。[診断用の時計](research/probes/table/trace.h)はこのビルドだけに含まれます。診断用の `NT_TOUCH=1` で、入力の検査前に対象の ID・点数・公開状態を読みます。先読みも取引の計測区間に入ります。[集計](research/probes/table/report_trace.py)は各工程と再起動時の内訳を別々の CSV に出力します。

[比較結果](../naxus-docs/development/dbms/background-checkpoint.md)と[保存・再開手順の設計](../naxus-docs/adr/dbms/0016-background-checkpoint.md)を参照してください。前節と同じ macOS の SDK・仮想環境・ローカル PostgreSQL を使います。[初版](../naxus-docs/development/dbms/table-wal.md)の比較用にコミット `53ba8db` がローカル履歴に必要です。スクリプトはこの版のソースを `git show` で一時ディレクトリに取り出し、同じ SDK でビルドします。

```sh
.work/layout312/bin/python -B research/probes/table/check_wal.py .work/sdk
.work/layout312/bin/python -B research/probes/table/wal_probe.py .work/sdk
.work/layout312/bin/python -B research/probes/table/wal_probe.py .work/sdk --reverse --out research/probes/table/out/background-reverse
.work/layout312/bin/python -B research/probes/table/wal_probe.py .work/sdk --current-only --out research/probes/table/out/background-current
.work/layout312/bin/python -B research/probes/table/report_wal.py times research/probes/table/out/background > research/probes/table/out/background-times.csv
.work/layout312/bin/python -B research/probes/table/report_wal.py costs research/probes/table/out/background > research/probes/table/out/background-costs.csv
.work/layout312/bin/python -B research/probes/table/report_wal.py events research/probes/table/out/background > research/probes/table/out/background-events.csv
.work/layout312/bin/python -B research/probes/table/checkpoint_pressure.py .work/sdk
.work/layout312/bin/python -B research/probes/table/reopen_wal.py .work/sdk
```

- [試験サーバー](research/probes/table/src/main.nx)の `wal` は専用ディレクトリで作成した未編集の部分索引付き表を占有します。[WAL](research/probes/table/wal.h)と[書き戻し](research/probes/table/checkpoint.h)は `table.wal`、`table.pages`、`table.pool` を元表と同じ場所に保持します。作業用に `.pages.next` と `.wal.next` を使用します。元表単独のコピーには変更が含まれません。旧版の保存済みページとの互換性はなく、旧版の検証には当時のバイナリを使います。
- 4 KiB の変更ページは既定で 4,096 枚、次の変更で 3,072 枚を超える前に書き戻しを開始します。試験用の `NT_FRAMES` で上限を変えられます。ログが残った表は同じ上限で開いてください。範囲の二分探索は Naxus、ページごとの点数読取と加算は C の `nt_span` が担当します。
- [check_wal.py](research/probes/table/check_wal.py) は同じ ID の再更新、書き戻し中の停止、ページの破損、変更分の出力量、ページ境界を検査します。[checkpoint_pressure.py](research/probes/table/checkpoint_pressure.py) は上限を 96 枚に下げた連続更新、[reopen_wal.py](research/probes/table/reopen_wal.py) は 1,000 万件で書き戻し前後各 16 回の起動を確認します。
- [wal_probe.py](research/probes/table/wal_probe.py) は一時クラスタと行・列の新旧 4 表を作り、試行ごとの CSV と実行計画・検算・書き戻し情報の JSON を出力します。動作確認は `--sizes 100000 --rounds 3 --out research/probes/table/out/background-smoke` を指定します。[report_wal.py](research/probes/table/report_wal.py) は 3 規模で各操作 120 回の検査と集計を行います。順番を反転した回は `research/probes/table/out/background-reverse`、旧版の表を外して現行版と PostgreSQL だけで比較した回は `research/probes/table/out/background-current` を入力にして集計します。

## 主キー索引を共通にしたファイル配置の比較

次の順で実行します。最後の試験は最初の試験でビルドした Release バイナリを使用します。

```sh
python3 -B research/probes/disk/check.py .work/sdk
python3 -B research/probes/disk/report.py
python3 -B research/probes/disk/reuse.py
```

[check.py](research/probes/disk/check.py) は 8,192 行の合成データを一時ディレクトリに作ります。行全体をまとめる方式、数値 4 列をまとめて本文から分離する方式、数値を列ごとに分ける方式を比較します。初期状態と更新・削除後に、主キー検索、本文を省いた取得、単一列集計、条件付き集計を検算します。更新後は別プロセスの [Naxus 検証プログラム](research/probes/disk/src/main.nx)でも索引と全行を照合します。

[reuse.py](research/probes/disk/reuse.py) は行形式で本文の拡大と復元を 8 回繰り返し、移動先を末尾に限る場合と、既存ページの空きを再利用する場合を比較します。論理データを毎回元に戻し、ファイル長と書込量の変化を調べます。

位置指定の読み書きには [Python の試験用実装](research/probes/disk/layout.py)を使います。時間には Python の処理が含まれます。バイト数は `pread` と `pwrite` の転送量です。主キー索引はメモリ上に置き、OS キャッシュの破棄や永続化の同期は行いません。結果は `research/probes/disk/out/` の `disk.csv`、`summary.csv`、`reuse.csv` に出力します。

## Metal での結合順序探索と実行（M29.8）

macOS arm64 で `sh research/probes/query/run.sh` を実行します。[研究用の試験](research/probes/query/probe.mm)は、合成列を使って 4〜11 表の結合、単純検索、絞り込み、集計を比較します。CPU 動的計画法・並列全探索と Metal 全探索を[独立に検算](tests/research/check_query.py)します。製品の永続表には接続しません。

先頭に表示する一時ディレクトリに試行別 CSV と中央値（µs）を保存します。標準実行は Metal 必須で、続いて予算制限と CPU 単独を検査します。引数 `auto` はデバイス取得不能時に CPU へ切り替え、`cpu` は Metal を初期化しません。

## Apple Silicon での GPU 予備試験

Metal デバイスを利用できる macOS arm64 で実行します。合成データだけを使用します。

```sh
sh research/probes/gpu/run.sh build
python3 -B research/probes/gpu/pages.py
sh research/probes/gpu/run.sh measure
sh research/probes/gpu/run.sh report
```

- [ページ読込](research/probes/gpu/pages.mm)では、上記の 36 条件で更新・削除したファイルを再生成します。GPU が索引とページから数値を読み、CPU が件数、金額、カウンター、条件付き金額を合計し、Python の期待値と照合します。
- [列集計](research/probes/gpu/aggregate.mm)では、CPU 単独、CPU 並列、Metal の共有バッファを再利用する場合、毎回入力をコピーする場合の時間を比較します。条件付き集計では CPU の NEON 命令を使います。金額は 100 万未満の非負整数で、部分和の上限を試験データに合わせています。
- [結合順序](research/probes/gpu/plans.mm)では、先頭の表を固定し、残る 5〜10 表を並べるコストを合成統計から計算します。CPU と GPU の全探索、CPU で部分集合の結果を再利用する動的計画法を比較します。実際の結合処理は含みません。

`measure` は各試験を 3 回起動し、`research/probes/gpu/out/` に CSV を保存します。`report` は [集計結果](research/probes/gpu/aggregate.py)と[計画のコスト](research/probes/gpu/plans.py)を Python で独立に検算し、中央値をマイクロ秒で表示します。GPU の応答時間は命令の準備、完了待ち、CPU での最終集計を含みます。ファイル読込、初回コンパイル、バッファ確保は計測外です。

## M29.1.1 の検証結果

2026-12-23 に Apple M4、macOS arm64、Apple clang 21.0.0、Naxus 製開発 SDK（`naxus` の `719bbc9`）で確認しました。

- 入出力 12 件が成功し、ファイル配置 36 条件で更新・削除後の再読込に Debug・Release の両方で成功しました。破損例 34 件は期待値との照合を含めて検出しました。Metal によるページ読込でも 144 項目が一致しました。
- 8 KiB ページ、初期充填率の上限 90%、本文 768〜3,072 バイトの例では、本文を含む 1 件の取得が行形式で 1 ページ、本文分離で 2 ページ、列別で 5 ページでした。金額 1 列の合計に必要な読込量は順に 20,488、128、32 KiB でした。
- 16,777,216 行の分類 7 の金額合計は、NEON を使う並列 CPU で 1.26 ms、共有バッファを再利用する GPU で 1.88 ms、毎回コピーする GPU で 5.07 ms でした。結合順序 3,628,800 通りの全探索では並列 CPU が 11.45 ms、GPU が 7.56 ms でした。同じ合成コストモデルで CPU の動的計画法は 6.90 µs で同じ最小コストを求めました。

これらは合成データの予備試験です。製品の保存方式と GPU を使う条件は未決定です。

## 次の工程

M29.5 の[記事クエリ](../naxus-docs/development/dbms/articles.md)で、公開記事の絞り込みと混在取引の性能を継続して確認します。正式採用には同等の条件で PostgreSQL と同等以上の性能が必要です。
