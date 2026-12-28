# DBMS 性能比較基盤

現状の照会には[保存した性能と処理別の内訳](../../naxus-docs/development/dbms/sql-current-steps.md)・[全操作の記録](../../naxus-docs/development/dbms/sql-view-range.md)を使います。対象バイナリ、DB の版と設定、実行環境、SQL・入力件数、接続方法、計時範囲、集計条件が同じなら再実行しません。表示や集計の変更には保存済み CSV を使います。条件変更時は該当する測定の現行値、条件、原票への参照を更新し、旧条件も残します。

同じ記事に対する読み書き、更新の競合、再起動後の内容を PostgreSQL、MySQL、Oracle AI Database Free で確認します。検索では、公開状態に一致する件数を変え、索引を使う計画と全表を読む計画の選択を調べます。

分析用の集計では ClickHouse と DuckDB を加えて 5 製品で比較します。トランザクションと更新競合の試験は従来の 3 製品が対象です。

## 変更前にサーバー SQL の読取範囲を調べる

性能改善は、対象の操作で原因を確認してから3件ずつまとめて適用します。例えば [主キー範囲の診断](workloads/sql_read_scope.py) は、256行と4,096行の同じ入力でストレージへの要求範囲、復号行数、キーと値の合計バイト数、応答行数を記録します。全件の集約、1件検索、空の範囲も対照にし、結果と世代、試験 DB の内容を検査します。

```sh
python3 -B -m benchmarks.workloads.sql_read_scope .work/sdk .work/before.csv --src .work/step-01/current/src
python3 -B -m benchmarks.workloads.sql_read_scope .work/sdk .work/after.csv
```

比較元は前工程の一括測定で保存したソースを使います。診断は一時コピーにだけ計数処理を追加し、専用の DB で実行します。バイト数は復号対象の大きさです。物理 I/O 量や実行時間は別に測定します。

## サーバー SQL の主キー検索を区間ごとに測る

[主キー検索の診断](workloads/sql_read_phases.py)は一時コピーのサーバーだけに計時処理を加えます。4,096行で同じ主キー列を使い、文ごとの自動確定と明示取引内の読取を交互に8巡実行します。各巡16件の予熱と256件の本測定で、結果・世代・元 DB の内容を照合します。

```sh
python3 -B -m benchmarks.workloads.sql_read_phases .work/sdk .work/phases-before.csv --src .work/step-01/current/src --storage .work/files-before.csv
python3 -B -m benchmarks.workloads.sql_read_phases .work/sdk .work/phases-after.csv --storage .work/files-after.csv
```

CSV の時間は文の処理開始から応答準備までの各区間の中央値です。明示取引の BEGIN と COMMIT は対象外です。起動数は SELECT 中の読取用の子の生成回数です。通常版の通信を含む時間は次の交互測定で確認します。

任意の [`--storage`](workloads/sql_storage_checks.py) で、接続側の `check_head` の内訳を別の CSV に記録できます。対象は管理ファイル、ノード、WAL ディレクトリ、WAL 2本です。回数は各巡の合計、時間は文ごとの所要時間の中央値です。全体行は文内で各対象の時間を合計してから中央値を取ります。再利用時に接続側が開き直さない場合も、子の再検査は世代受信待ちに含まれます。

[`--catalog`](workloads/sql_catalog_reads.py) はカタログの種類ごとに、子への実際の要求数、受信回数、受信バイト数、送受信時間を記録します。受信時間には子の処理を待つ時間も含みます。計画区間は `sql_bound` から `sql_setup` の入口までです。`--storage` と同時には指定できません。

```sh
python3 -B -m benchmarks.workloads.sql_read_phases .work/sdk .work/timing-before.csv --src .work/step-01/current/src --catalog .work/catalog-before.csv
python3 -B -m benchmarks.workloads.sql_read_phases .work/sdk .work/timing-after.csv --catalog .work/catalog-after.csv
```

[`--row`](workloads/sql_row_reads.py) は、行要求の送受信、復号、切断・期限確認、列の取得と評価、結果の作成を記録します。子の処理とファイル読取は送受信に含まれ、poll と peek は切断・期限確認に含まれます。件数とバイト数は各巡の合計、時間は文ごとの中央値です。`--storage`、`--catalog`、`--row` は一度に1種類だけ指定できます。

主キー検索では単独の世代確認と、確認を兼ねた行要求を別々に数えます。後者では保存先の検査と世代固定が行要求の待ち時間に含まれます。前後比較には文ごとに両区間を足してから中央値を求めた「世代確認と行取得・評価」を使います。文末のロック解放は別区間です。[測定例](../../naxus-docs/development/dbms/sql-view-range.md)

```sh
python3 -B -m benchmarks.workloads.sql_read_phases .work/sdk .work/phase-old.csv --src .work/step-01/current/src --row .work/row-old.csv
python3 -B -m benchmarks.workloads.sql_read_phases .work/sdk .work/phase-new.csv --row .work/row-new.csv
```

## 対象操作の簡易測定

同じ操作の改善3件をまとめ、該当する機能試験と対象操作の簡易測定を1回ずつ行います。変更内容と結果を保存し、次の3件で繰り返します。効果は3件の合計として扱い、悪化や失敗があれば切り分けます。比較元には自分でビルドした信頼できる一括測定、サーバー単独測定または簡易測定の出力先を使います。保存済みの実行ファイルを使い、新しい試験 DB で変更前と変更後の両方を測ります。

~~~sh
mise run benchmark -- .work/quick-01 --quick aggregate --previous .work/step-01
~~~

- 操作名は [OPS](workloads/embedded_sql_model.py) の17操作から選びます。例えば主キー検索は `point`、16件範囲は `range16`、集約は `aggregate`、更新は `update` です。登録・削除は正しい初期状態と終了状態を保つため両方、DDL は表作成から表削除までの5操作を実行します。
- 簡易測定では両方の実行ファイルで、別々の一時 DB を1回ずつ初期化して破棄します。ここでは SQL を実行しません。事前の初期化時間は `logs/*/measured.log` の `prepare`、各巡の新規 DB の初期化時間は `measured/` 配下の各結果の `init_seconds` に秒単位で記録します。どちらも SQL の計時から除きます。事前初期化の有無が異なる測定は分けて扱います。
- 256行と4,096行で既定は各2巡、実行順は変更前→変更後、変更後→変更前です。1巡の予熱16件、本測定256件、応答・世代・保存済みの行・索引の検査は維持します。隔離実行では元 DB の検査を維持します。失敗後の再送はしません。中断時の `--resume` には同じ操作を指定します。
- 2巡の判断が割れた場合に限って対象操作を再確認するには、別の出力先で `--quick aggregate --quick-rounds 4` のように指定します。2巡ずつ両順序で測り、4巡の中央値と改善した巡数を記録します。先の2巡は保存し、4巡と合算しません。`--resume` は同じ操作と巡数を指定します。巡数の違う前工程を指定しても再利用するのは実行ファイルだけです。
- `changes.csv` に成功件数毎秒、p50・p95・p99 と改善した巡数を記録します。各要求は `measured/` にあり、対象操作と巡数は `finished.json` で確認できます。対象外の操作は未測定です。既定では組み込み版と PostgreSQL は起動しません。簡易測定は全体の採用判定から除きます。

### PostgreSQL を同じ巡で比較する

対象操作の差を確認するときは `--quick-postgres` を加えます。変更前と変更後のサーバー SQL を測り、同じ巡で PostgreSQL を専用の空のクラスタと Unix ソケットで測ります。既存のクラスタは使用しません。pg_config、PostgreSQL のサーバー用ツール、psql、libpq が必要です。

```sh
mise run benchmark -- .work/quick-pg-01 --quick aggregate --quick-postgres --previous .work/step-01
```

- 既定の2巡と任意の4巡では、奇数巡は変更前→変更後→PostgreSQL、偶数巡は逆順です。初期化と接続は計時外です。失敗後に同じ要求を送り直しません。`--resume` では操作・巡数・PostgreSQL の有無・バージョン・クライアント・入力と、完了済みの連続した結果のハッシュを検査します。
- 実行順の影響を調べるときは `--quick-postgres --quick-rounds 6` を指定できます。3者を並べる全6通りを1回ずつ試します。2巡ごとに先頭を交代し、偶数巡は直前の逆順です。各方式は各規模の1番目・2番目・3番目を各2回、規模の順序ごとに各1回担当します。2巡・4巡とは合算しません。PostgreSQL を含まない簡易測定では6巡を指定できません。
- PostgreSQL は一括測定と同じ SQL、キー、予熱、計時区間、永続化設定と応答検査で、対象操作と依存操作だけを実行します。挿入と削除は両方、DDL は5操作をまとめます。隔離実行は PostgreSQL のロールバックと差分検査の有無が異なるため参考値です。サーバー SQL は Python から SQL 本文を毎回送り、PostgreSQL は C と libpq で DDL 以外を準備済み文として実行します。
- 変更前後は `changes.csv`、変更後と PostgreSQL は `postgres.csv` に分けます。各指標は巡ごとの中央値です。各巡でサーバー SQL が上回った回数を併記し、同値は勝数に加えません。隔離実行に失敗した規模は3者分の比較を欠測にします。原票と設定は `measured/`、PostgreSQL の情報と集計のハッシュは `finished.json` に残します。
- サーバー SQL の4件一括確定と4件取消は、各中間応答の解読と成功検査後に次の文を送ります。最終応答の受信まで計時し、更新と最終応答のバイト列を保持して後から1件ずつ値・取引状態を照合します。簡易比較と一括測定で共通です。環境に `group_replies=checked-wire-v1` と Python の回収設定、各ブロックに予熱込みの `client_collections` を記録します。回収は無効化せず計時からも引きません。[旧条件との違いと実測](../../naxus-docs/development/dbms/sql-transaction-client.md)

- 操作選択は PostgreSQL クライアントの簡易測定用ビルドだけで有効です。一括測定のクライアントは従来のままです。組み込み版のビルドと測定は行いません。この結果だけでは正式採用を判定しません。

## サーバー SQL だけで変更前後を測る

サーバーの全操作に及ぶ影響を確認するときは、DBMS 直下で実行します。初回の比較元には前工程の一括測定の出力先を指定します。以後、同じ工程で次の3件を試すときは直前のサーバー単独測定の出力も使えます。比較元の Release バイナリを起動するため、自分でビルドした信頼できる出力だけを指定します。

```sh
mise run benchmark -- .work/step-02-pair --server-only --previous .work/step-01
```

4件取引の最終応答で通信エラーが起きた場合、`measured.log` に確定・取消の区別、完了件数と予熱を含めた反復番号を残します。失敗した要求は同じ DB に再送しません。

- 同じ SDK、入力、認証済み接続の条件で、変更前と変更後のサーバーを交互に実行します。全17操作 × 2規模、各巡16件の予熱と256件の本測定を8巡行います。v5 の通常 SQL と v6 の隔離を区別します。組み込み版と PostgreSQL は起動しません。
- [操作別の集計](reports/server_pair.py)は `changes.csv` に成功件数/秒、p50・p95・p99 の前後の中央値、変更後÷変更前、改善した巡数を出力します。1巡でも隔離に失敗した規模は隔離の速度比較から除外し、`preview-failures.csv` に残します。中断履歴・欠測と `--resume` の扱いは一括測定と共通です。
- サーバー単独の結果から正式採用は判断しません。工程の最終確認時に正しさを検査し、以下の一括測定を実施します。一括測定の `--previous` には前回の**一括測定**の出力先を指定します。

## 工程ごとの一括測定

工程の最終確認時または正式採用を判断するときに、DBMS 直下から新しい出力先を指定して実行します。直前の工程の出力を残し、次回の `--previous` に渡します。初回だけ比較元がなければ省略できます。事前に下記の macOS 環境、固定 SDK と公開時の Git オブジェクトを用意します。測定基盤だけを検査する場合は `mise run test-benchmark` を使います。

```sh
mise run benchmark -- .work/step-02 --previous .work/step-01
# 同じ処理を Python から起動する場合
.work/layout312/bin/python -B -m benchmarks.milestone .work/step-02 --previous .work/step-01
```

[一括実行](milestone.py)は入力を専用ディレクトリに固定し、同一リポジトリの worktree 間で二重起動を防ぎます。他のビルドや高負荷試験とは時間を分けます。試験 DB は毎回新規に作ります。公開版は 738c834 に固定し、KV とサーバー SQL で作業版と交互に実行します。組み込み SQL は公開版に含まれません。

| 計測 | 必ず実行する範囲 |
|---|---|
| 組み込み KV | 永続・一時・メモリで6操作、258キー、各512件 × 16巡。公開版3方式と PostgreSQL も測定 |
| サーバー SQL と組み込み SQL | サーバー新旧と組み込み3方式、PostgreSQL で全17操作、256行・4,096行、各256件 × 8巡 |
| 読取世代 | サーバー新旧で4,096行、文ごとの選択と1取引での固定を各8巡 |
| 組み込み SQL の再検査 | 3方式と PostgreSQL の17操作を独立に再測定し、計時と分けて資源量を記録。永続方式と PostgreSQL は強制停止後の再起動と取得、代表計画も両規模で8巡 |

各方式の予熱は操作ごとに16件です。採用判定の対象は永続 KV、永続 SQL、サーバー SQL です。SQL の隔離実行は返す内容が異なるため参考値です。比較先の PostgreSQL は KV と SQL で設定・入力が異なります。別方式で得た結果は流用しません。

- `inputs.json` は対象と比較元、各ファイルのハッシュです。`logs/` は実行ごとの記録、`*.ok` は完了段階ごとの出力とハッシュです。生データ、試験用バイナリ、ログは公開しません。
- `csv/operations.csv` は操作別の毎秒成功件数、p50・p95・p99 と対 PostgreSQL 判定、`csv/rounds.csv` は巡別、`csv/preview-failures.csv` は隔離の中断です。`reads/snapshot.csv` は読取世代の比較、`resources/` は独立の組み込み再測定、資源量と再起動です。
- [前工程との差](reports/milestone.py)は `changes.csv` に同じ方式・規模・操作・指標ごとの前回値、今回値、比を出します。比較元の原票も検査します。別時点の測定なので増減だけで原因を断定しません。公開版との交互比較は別の列です。
- 実行中に失敗したら `logs/` を確認します。中断した要求は再送しません。入力が変わらなければ同じコマンドに `--resume` を付けられます。完了した段階のハッシュを検査し、SQL の交互比較では記録済みの連続した巡・規模・方式を再利用します。未完了分は新しい DB で実行します。他の段階は未完了の出力をログに退避してその段階からやり直します。入力を変える場合は別の出力先を使います。
- `finished.json` がなければ未完了です。中断履歴や欠測が残る場合は集計後も終了コード2を返します。終了コード0は測定完了を示します。採用は速度、正しさ、復旧、資源量を操作別に確認して判断します。

以下は個別の再現・診断用です。工程の完了確認には一括測定を使います。

## 組み込み KV・組み込み SQL・サーバー SQL の比較

macOS arm64 で DBMS 直下から実行します。固定 SDK、Python 3.12、Xcode コマンドラインツール、json-c、PostgreSQL 19.0 一式を用意します。一般ユーザーで専用 worktree を使用し、ほかの高負荷試験と重ねません。公開版のソースはローカル Git から取り出します。KV の外部照合には同じ worktree でビルドした kv-bulk を使います。

```sh
set -e
py=.work/layout312/bin/python
sdk=.work/sdk
d=$(mktemp -d .work/compare.XXXXXX)
(cd "$sdk" && shasum -a 256 -c SHA256SUMS)
mkdir "$d/old"
git archive 738c834b85a6a3018de2dc57d352c22e6dff7abc src tools/build benchmarks/embedded | tar -x -C "$d/old"
"$py" -B -m tools.build.build "$sdk"
"$py" -B "$d/old/tools/build/embedded.py" "$sdk" benchmarks/embedded "$d/old-kv"
"$py" -B "$d/old/tools/build/sql.py" "$sdk"
"$py" -B -m tools.build.sql "$sdk"
for i in 1 2
do
  "$py" -B -m benchmarks.workloads.embedded "$sdk" "$d/kv$i" --baseline "$d/old-kv" --rounds 8 --postgres
done
old="$d/old/out/release/naxus-dbms"
current=out/release/naxus-dbms
"$py" -B -m benchmarks.workloads.server_sql "$sdk" "$d/measured" "$current" "$old" --rounds 8 --samples 256
"$py" -B -m benchmarks.workloads.sql_snapshot "$d/measured" "$d/reads" "$current" "$old"
"$py" -B -m benchmarks.reports.server_sql "$d/measured" "$d/csv" "$d/kv1" "$d/kv2"
"$py" -B -m tests.unit.check_server_sql_benchmark
```

- [KV](workloads/embedded.py) は258キーの従来の6操作です。[SQL](workloads/server_sql.py) は組み込みアプリと同じ初期表、入力順、16操作と参考の隔離実行です。PostgreSQL はそれぞれの試験専用の新規クラスタを使います。各方式で新しい DB を作り、既存 DB は開きません。SQL の実行順ではサーバーの新旧を隣接させ、先行する版を交互に入れ替えます。
- 通常のサーバー測定は認証済みの単一接続で v5 の要求送信から応答受信までです。v6 の隔離は毎回専用の認証済み接続を用意し、接続と認証を計時から外します。隔離が拒否された場合やソケットの受信待ちがタイムアウトになった場合は再送せず、その区間を終了します。元 DB の内容を検査してから独立した DDL に進みます。欠測した方式・規模の隔離速度は集計から外し、失敗を別表に残します。ヘッダーや本文の途中で切断した場合も隔離はその区間を打ち切り、通常 SQL の失敗は試験を中断します。
- [読取世代の比較](workloads/sql_snapshot.py)では、同じ接続で主キー検索ごとに世代を選ぶ場合と1取引で固定する場合を比較します。成立条件が異なるため正式採用の判定には使いません。
- [集計](reports/server_sql.py)は DB の起動を伴いません。方式・操作ごとの結果、巡別の統計、隔離失敗の CSV と summary.json を未使用の出力先に書きます。公表値の単位・判定と制約は[測定記録](../../naxus-docs/development/dbms/server-sql-performance.md)に記載しています。

## M29.10.2.5　組み込み SQL の操作別性能

DBMS 直下で macOS arm64、固定 SDK、Python 3.12、Xcode コマンドラインツール、json-c（既定は `/opt/homebrew/opt/json-c`、変更時は `JSON_C_PREFIX` を指定）を使います。比較時は PostgreSQL 19.0 の pg_config、libpq、サーバーと psql を用意します。一般ユーザーで他の高負荷試験と重ねずに実行します。

```sh
set -e
py=.work/layout312/bin/python
sdk=.work/sdk
dest=$(mktemp -d .work/sql5.XXXXXX)
(cd "$sdk" && shasum -a 256 -c SHA256SUMS)
"$py" -B -m benchmarks.workloads.embedded_sql "$sdk" "$dest/report" --postgres --rounds 8 --samples 256
"$py" -B -m benchmarks.workloads.sql_restart "$sdk" "$dest/restart" --rounds 8
"$py" -B -m benchmarks.reports.embedded_sql "$dest/report" "$dest/csv" --restart "$dest/restart"
```

- [独立アプリ](embedded_sql/main.nx)が SqlDatabase を直接呼びます。PostgreSQL のみ専用クラスタを作り、[libpq クライアント](drivers/embedded_sql_pg.c)で同じ入力を測ります。接続と初期化は計時外です。専用の新規保存先だけを使用します。再起動試験では試験用プロセスを強制停止します。
- DBMS 単独では `--postgres` を外し、再起動試験と集計の `--restart` を省きます。短縮試験は `--rounds 1 --samples 2` で実行できます。対照なしや標本不足では速度条件を達成したと判定しません。
- [操作と判定条件](workloads/embedded_sql_model.py)は、各規模で個別に成功件数/秒と応答時間の p50・p95・p99 を比較します。メモリ、一時、隔離実行は参考です。速度条件だけでは正式採用にしません。失敗時は再送せず中止します。
- 出力先の report に生の時間、環境、ソースのハッシュ、資源量と集計、restart に再起動と代表計画の JSON を保存します。集計は DB を起動せずに再実行でき、別の新しい出力先に操作別・巡別・資源量・再起動の CSV を生成します。[測定結果と適用範囲](../../naxus-docs/development/dbms/embedded-sql-performance.md)

## M29.10.1.7　独立アプリの組み込み KV

DBMS リポジトリ直下で実行します。macOS arm64、固定 SDK、Python 3.12、Xcode コマンドラインツールを使います。永続 DB の外部照合用に kv-bulk を先にビルドします。出力先は毎回新しいディレクトリを指定します。

```sh
py=.work/layout312/bin/python
"$py" -B -m tools.build.build .work/sdk
"$py" -B -m benchmarks.workloads.embedded .work/sdk .work/kv-report --rounds 8
```

3方式は同一の [Naxus アプリ](embedded/main.nx) を使い、通常の Release 版に [観測用の C コード](embedded/host.c) をリンクします。サーバーや IDE は不要です。任意の PostgreSQL 対照を加える場合は最後のコマンドに `--postgres` を付けます。pg_config、サーバーの各ツール、psql、libpq が必要です。各回の対照専用に空のクラスタを初期化し、専用の Unix ソケットで接続します。TCP 待受は無効です。既存のインスタンスには接続しません。

[実行と集計](workloads/embedded.py)は同じビルドを繰り返し使い、各組の順序を反転して次の組で開始位置を変えます。計時には DB 作成、予熱、結果検査、容量の観測、再オープンを含めません。各方式の JSON に操作別の予熱16件と本測定512件を ns 単位で保存します。summary.json は各巡で昇順の256、487、507番目を選び、巡間の中央値を µs で示します。bytes と live_heap はバイト単位です。永続の各観測点で wal_bytes を記録します。3方式とも最後の close の時間を close_ns に分け、その巡間中央値を close_us で示します。旧アプリで取得できない場合は集計しません。対照の各 JSON に PostgreSQL の同期設定を残します。environment.json にビルド環境とソースのハッシュを記録します。測定中に別の重い試験を重ねないでください。

前後比較では、変更前の DBMS で同じ測定アプリをビルドし、その実行ファイルを --baseline で指定します。自身でビルドした信頼できるファイルを使用してください。各方式で旧版と新版を隣り合わせて測り、偶数巡ではすべての順番を逆にします。比較元の結果は baseline- で始まる方式名に分けて記録します。PostgreSQL 対照は各巡1回です。

```sh
# 変更前のツリーで保存
"$py" -B -m tools.build.embedded .work/sdk benchmarks/embedded .work/kv-before
# 変更後のツリーで実行。別ツリーの場合は比較元のパスを読み替えます。
"$py" -B -m benchmarks.workloads.embedded .work/sdk .work/kv-paired --baseline .work/kv-before --postgres --rounds 8
```

### メモリ方式の単一取得を調べる

[原因調査用のコマンド](workloads/embedded_get.py)は同じ独立アプリの通常版と、一時ディレクトリに作った診断用の2種類のビルドを比較します。出力先は新しいパスを指定します。専用 SDK を使い、他の負荷試験が止まっている時間に実行します。PostgreSQL は不要です。

```sh
.work/layout312/bin/python -B -m benchmarks.workloads.embedded_get .work/sdk .work/get-profile --rounds 12
```

単一取得中にシグナルマスクを保存する範囲を切り替えます。通常版が original（M29.10.1.7 は setjmp、M29.10.1.8 は sigsetjmp の保存フラグ0）、診断版で全保存が saved、bk_get だけ省略が skip_bk_get、全省略が skip_all です。回復点の数と区間の時間は別の観測用ビルドで trace_saved と trace_all に記録します。診断用の変更は一時コピーだけに適用し、計測後に実行ファイルを破棄します。

summary.json には単一取得の p50、p95、p99 を µs 単位で出力します。phase_p50 は予熱を除き、取得ごとに指定区間を合計してから中央値を求めます。観測用の各巡の JSON の trace は、区間ごとに経過 ns、回復点の設置回数、そのうち bk_get の回数の順です。[結果と判断の範囲](../../naxus-docs/development/dbms/embedded.md)

### 永続書き込みの時間を分ける

[実行・集計](workloads/embedded_write.py)は、永続方式で通常版と[計測用のコード](drivers/embedded_write.h)を一時コピーに加えた版を比較します。独立アプリは共通で、同期と世代公開は通常どおり実行します。先に kv-bulk をビルドし、新しい出力先を指定します。

```sh
.work/layout312/bin/python -B -m benchmarks.workloads.embedded_write .work/sdk .work/write-profile --rounds 8
```

--baseline で信頼できる旧版の測定アプリ、--postgres で専用の PostgreSQL を追加できます。各巡の trace は予熱16件を含む操作別の19区間の時間（ns）、同期回数、追記 WAL、今回書き戻した変更ページと管理情報のバイト数、ページ書き込みの分割数です。M29.10.1.9 からは要求の先頭で以前の世代の書き戻しが進む場合があります。M29.10.1.10 以降の2世代形式では、通常公開時の head_inspect に既存ファイルのオープンと照合を含め、head_bytes に書き込んだ長さ情報も含めます。M29.10.1.13 からは管理ファイルを初めて更新する時だけ開き、以後の head_inspect はパスと保持中の FD の照合を含みます。head_close は保持を続ける場合も同期後の計測点間の時間を含みます。初期化と拡張では固定ヘッダーと両領域を書き込みます。実行しない区間は0、複数回実行する区間は合算します。summary.json の trace.breakdown は各要求内で区間を合計してから集計します。phase_ で始まる6区間は重複しません。all_syncs は WAL 同期と今回実行した書き戻しの同期の合計です。largest_excess_count は各巡の遅い6件で、残りの要求の中央値から最も長く延びた区間の出現回数です。[調査結果と制約](../../naxus-docs/development/dbms/embedded.md)

### キャッシュ容量を超える範囲検索

[配置別の独立アプリ](embedded_range/main.nx)は32バイトの値を4,096件登録して閉じ、再オープン後に16件ずつ512回読みます。キー順に登録する条件と、i × 73 mod 4,096 の順に登録する条件で検索順は同じです。予熱は行いません。OS のファイルキャッシュは維持します。接続時の検査と登録の時間は含めません。

```sh
py=.work/layout312/bin/python
"$py" -B -m tools.build.build .work/sdk
"$py" -B -m benchmarks.workloads.embedded_range .work/sdk .work/kv-range --rounds 8
```

--baseline には同じ benchmarks/embedded_range を変更前にビルドした実行ファイルを指定できます。新旧の実行順は巡ごとに反転します。各検索でキーと値を照合し、終了後に全件、取引番号、領域、WAL 回収を検査します。summary.json は各巡の p50 / p95 / p99 の中央値と全巡の最大時間を µs で、各巡のファイルは個々の所要時間を ns で示します。[3方式の測定と配置別の結果](../../naxus-docs/development/dbms/embedded.md)

## M29.2 の PostgreSQL 試験

[公開率と配置](workloads/access.py)、[本文取得率と集計回数](workloads/body_access.py)を PostgreSQL サーバーの内部で計時します。接続ごとの一時表と `pg_temp` の関数を使います。実行前に試験用の pg が停止していることを確認し、リポジトリ直下で実行します。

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
    python3 -B -m workloads.body_access
    python3 -B -m workloads.access
)
```

両コマンドは `benchmarks/out/body-access.json`、`benchmarks/out/access.json` を上書きします。各コマンドに `--report` を付けると、Docker を起動せずに保存済みの結果を再集計できます。[測定条件と結果](../../naxus-docs/development/dbms/access.md)を参照してください。

## 一括実行

Docker Desktop（Linux ARM64、Compose v2）と Python 3 を使います。検証環境は Apple Silicon、Docker の仮想マシンに CPU 10 個と約 7.65 GiB を割り当てた構成です。各 DB コンテナの上限は CPU 2 個と 3 GiB です。[Compose 設定](docker/compose.yaml)でイメージのダイジェストを、[クライアント](docker/client/requirements.txt)でドライバーの版を固定しています。

リポジトリ直下で実行します。

```sh
sh benchmarks/lab.sh test
sh benchmarks/lab.sh all
```

`test` はホストの Python 3.9 以降で動作し、Docker は使いません。`all` は次の順に実行し、終了時にこのプロジェクトのコンテナを停止します。

| コマンド | 内容 |
|---|---|
| `build` | クライアントをビルドします。測定コードとドライバーはこのイメージに入ります。 |
| `run` | 3 製品で新しい記事表を作り、競合と更新を検証し、検索と更新を測定します。 |
| `stop` → `verify` | コンテナを停止し、再起動後に 3 製品の全行・全列を照合します。 |
| `analytics` | 5 製品で同じデータを照合し、集計の応答時間を測ります。 |
| `internal` | 集計の通常実行と DB 内部の計測を交互に行います。 |
| `stop` | 専用の DB コンテナを停止し、表と認証情報を残します。 |

各コマンドは個別にも実行できます。測定コマンドは必要なサーバーを起動します。`verify` 単独では再起動を強制しません。停止を挟むには先に `stop` を実行します。`up` で更新用の 3 製品を起動し、`ps` で起動状態を確認できます。

[lab.sh](lab.sh) は専用プロジェクト `naxus-m29-lab` の内部ネットワークと専用ボリュームを使います。ホストにポートを公開しません。`out/lab.env` はローカルの認証情報です。共有や Git への追加を避け、ボリュームの利用中は保管してください。Oracle の軽量版では初回の `run` で FREEPDB1 に専用表領域と利用者 NXLAB を作ります。試験表は自動削除しません。繰り返し `run` を実行すると使用量が増えます。Oracle の試験用表領域は最大 1 GiB です。

## 結果と差分の読み方

成功時に `out/<表名>-<試験>-<日時>-<プロセス番号>.json` と同名の Markdown を保存します。`out/last` は直近の正常な `run` の表名です。失敗時の `.tmp` は集計対象外です。比較とレポートの再生成には Docker は不要です。ファイル名はコマンドが表示した実際の名前に置き換えます。

```sh
cd benchmarks
sh lab.sh report out/current.json
sh lab.sh compare out/baseline.json out/current.json >out/change.md
```

[レポート生成](reports/render.py)は生データから中央値を再計算します。比較では試験種別、入力仕様、予熱・反復数、製品の順序、記録された版と設定、ドライバー、集計 SQL、内部計測法の違いを検査します。正の差は処理時間の増加です。実行中の他の負荷、キャッシュ状態、ハードウェアの同一性は自動判定できません。小さな差だけで性能改善や劣化を確定しません。

`probes/engines` から移行した環境では既存の表と認証情報を再利用できます。過去の JSON はそのまま保管し、`report` と `compare` では測定条件を記録した新形式（schema 1）の JSON を使います。

## 構成

| 場所 | 責務 |
|---|---|
| [docker](docker/compose.yaml) | ネットワーク、永続ボリューム、上限、クライアント |
| [drivers](drivers/__init__.py) | 製品別の接続、初期化、計画取得、内部計測 |
| [datasets](datasets/articles.py) | 記事の論理データと期待値 |
| [workloads](workloads/common.py) | 共通の SQL、測定順、応答検証、[更新と再読込](workloads/transactions.py)、[集計](workloads/analytics.py) |
| [reports](reports/render.py) | JSON の検証と Markdown 出力、同条件の差分 |
| [tests](tests/test_benchmarks.py) | DB を使わない検算と異常系試験 |

[実行入口](run.py)が製品と試験を組み合わせます。測定用の依存はこのディレクトリ内に置きます。[Naxus の接続方針](drivers/naxus/README.md)は将来の実装用です。現時点で Naxus の数値は出力しません。

## 5 製品の集計比較

既に `run` が成功している場合は、次の手順で同じ表を再利用できます。クライアントに試験コードを含めるため、コードを変更したら再ビルドします。

```sh
cd benchmarks
sh lab.sh build
sh lab.sh analytics
sh lab.sh stop
```

[analytics.py](workloads/analytics.py) は `out/last` の表を使います。既存の 3 製品と ClickHouse のサーバーは `analytics` が起動します。DuckDB はクライアント内で動作し、専用ボリュームの `/data/articles.duckdb` に保存します。ClickHouse は ID 順の MergeTree、DuckDB は ID 順に投入した永続表を使います。両方とも最大 2 スレッドを指定し、DuckDB のメモリ設定は 2 GB、ClickHouse のクエリ結果キャッシュは無効です。

初回に追加の 2 製品で同じ規則から更新後の表を作ります。再実行時は保存済みの表を再利用します。5 製品すべてで本文と版を含む 10 万行の全列を Python の期待値と照合してから計測します。

| 項目 | 条件 | 戻り値 |
|---|---|---|
| range | ID 1,001〜2,000 | 件数、点数合計 |
| rare | 公開 100 件 | 件数、点数合計 |
| common | 非公開 99,900 件 | 件数、点数合計 |
| group | 全行を点数別に 97 組に分類 | 点数、件数、公開件数、ID 合計を点数順に取得 |

接続済みのクライアントで SQL 発行から結果取得までを測ります。2 回予熱し、5 製品の順番を巡回して各条件を 10 回測定します。すべての応答を照合し、設定・SQL・推定計画・生データ・中央値を `out/art_*-analytics-*.json` に保存します。4 サーバーは通信を含み、組み込みの DuckDB は同一プロセスで呼び出します。全行照合後の小規模な CPU 試験で、コールドスタートや GPU の性能は測りません。

## クライアントの往復を含まない時間

`run` が成功した表を使い、リポジトリ直下から次の順で実行します。

```sh
cd benchmarks
sh lab.sh build
sh lab.sh internal
sh lab.sh stop
```

[各ドライバーの内部計測](drivers/)と通常実行で同じ 4 種類の SQL を別々に実行します。2 回の予熱後に 10 回測定し、各回で先に測る方式を交替します。DB の順序も巡回します。通常実行は全結果を照合します。内部計測では MySQL、Oracle、ClickHouse の全結果、PostgreSQL の最上位の行数、DuckDB のプロファイルに記録された SQL を確認します。

| 製品 | 採用した内部時間 | 測定範囲 |
|---|---|---|
| PostgreSQL | [EXPLAIN ANALYZE](https://www.postgresql.org/docs/current/using-explain.htm) の Execution Time | TIMING OFF で演算ごとの時計読み取りを省きます。計画作成と行の送信は含みません。実行統計の収集は残ります。 |
| MySQL | [サーバーカーソル](https://dev.mysql.com/doc/refman/8.4/en/cursor-restrictions.html)の OPEN 前後の [SYSDATE(6)](https://dev.mysql.com/doc/refman/8.4/en/date-and-time-functions.html) | 内部一時表への結果の格納までを測ります。その後の FETCH と転送は含みません。試験用 DB 内に 4 個の一時的なプロシージャを作り、試験終了時に削除します。 |
| Oracle | PL/SQL 内の [SYSTIMESTAMP](https://docs.oracle.com/en/database/oracle/oracle-database/26/sqlrf/SYSTIMESTAMP.html) の差 | OPEN から [BULK COLLECT](https://docs.oracle.com/en/database/oracle/oracle-database/26/lnpls/bulk-sql-and-bulk-binding.html) と CLOSE までを測り、計測後に結果を返します。 |
| ClickHouse | [X-ClickHouse-Summary](https://clickhouse.com/blog/building-single-page-applications-with-clickhouse-and-http) の elapsed_ns | wait_end_of_query=1 で結果をバッファーに格納し、応答前に計測値を確定します。サーバー側の計画作成や結果の整形を含み得ます。 |
| DuckDB | [EXPLAIN ANALYZE](https://duckdb.org/dev/profiling) の JSON にある query.total_time | 組み込みで通信はありません。計画作成とプロファイリングを含む内部経過時間です。各演算の CPU 時間は合算しません。 |

`out/art_*-internal-*.json` と `out/art_*-scale-*.json` の `samples_ns` と `median_ms` は通常の応答時間、`internal_ns` と `internal_median_ms` は内部時間です。生データの単位は ns に換算しています。元のタイマー分解能は製品により異なります。

内部時間は CPU 専有時間とは異なり、I/O やスケジューリングの待ち時間も含み得ます。計測の負荷や実行方法が異なるため、通常実行より長くなる場合があります。両者の差を通信時間とみなすことはできません。

## 規模別の集計比較

[規模別の準備と検査](workloads/scale.py)は、通常の更新試験が終わった状態と同じ規則で、10 万件、100 万件、1,000 万件の表を別々に用意します。5 製品で記事の集計を検証します。更新・再起動の試験は通常の `all` で扱います。

**容量を確認してから実行します。** 1,000 万件の本文だけで圧縮前に 5.12 GB あります。実行環境では 3 規模の表、索引、各種ログ、一時領域などに、合わせて数十 GiB を使いました。Oracle の試験利用者 NXLAB に、通常の表領域とは別の NXSCALE を上限 9 GiB で割り当てます。専用コンテナ内での利用を前提としています。

リポジトリ直下から実行します。データ生成と計測が重ならないように順番に進めます。

```sh
cd benchmarks
(
    set -eu
    trap 'sh lab.sh stop' EXIT
    sh lab.sh test
    sh lab.sh build
    for n in 100000 1000000 10000000
    do
        sh lab.sh scale-prepare "$n"
    done
    for n in 100000 1000000 10000000
    do
        sh lab.sh scale "$n"
    done
)
```

- `scale-prepare` は 3 製品の表を 10 万件ずつ投入・確定し、公開状態の索引を作って統計を収集します。規模ごとの表名は `out/scale-件数` に保持し、通常の `out/last` は変更しません。途中で停止したときは同じコマンドで確定済みの最終 ID から再開できます。既存の表を削除せずに再利用するため、表名ファイルと `out/lab.env` はボリュームと一緒に保持してください。
- `scale` は ClickHouse と DuckDB の保存表を初回に生成し、以後は再利用します。各 DB で行数、ID の下限・上限・異なる ID 数、公開状態・点数・版・本文が規則に合わない行数を検査します。件数を N として `[N, 1, N, N, 0]` との一致が必要です。検査の SQL と結果は JSON の `verification` に残ります。
- 集計の ID 範囲は 1,001〜2,000、公開状態は ID の 1,000 の倍数だけ 1、点数別集計は 97 組です。内部計測と通常実行を交互に予熱 2 回、測定 10 回ずつ実行します。表の準備と全件検査の時間は計測に含めません。再測定だけなら `sh lab.sh scale 1000000` のように 1 規模を指定し、終了後に `sh lab.sh stop` を実行します。

結果ファイル名は `scale` が表示したものに置き換えます。3 規模の比較では `scale-report` が版・設定・測定法・順番・SQL の一致を確認し、中央値、100 万件から 1,000 万件への時間比、1,000 万件の第 1〜第 3 四分位数を表示します。通常の `compare` は従来どおり同一規模の比較専用です。

```sh
sh lab.sh scale-report out/100k.json out/1m.json out/10m.json >out/scale-summary.md
```

## 結合・並行更新・本文検索の比較

規模別に作った記事表を使い、条件を一つずつ変えて比較します。リポジトリ直下から、次のように実行します。対象規模の `scale-prepare` が完了していれば準備は省略できます。実行中はスリープと他の負荷を避けてください。

```sh
cd benchmarks
(
    set -eu
    trap 'sh lab.sh stop' EXIT
    sh lab.sh test
    sh lab.sh build
    sh lab.sh scale-prepare 100000
    sh lab.sh scale-prepare 1000000
    sh lab.sh joins 100000
    sh lab.sh joins 1000000
    sh lab.sh writers 1000000
    sh lab.sh textscan 100000
    sh lab.sh ducktext 100000
)
```

| コマンド | 比較条件と検算 |
|---|---|
| [joins](workloads/joins.py) | 5 製品で 97 行の点数表と結合します。明細のまま結合する SQL と、点数別に集計してから結合する SQL で、7 区分の件数・係数合計・ID 合計を照合します。予熱 2 周、測定 10 周です。上の手順に加えて 1,000 万件を用意すれば `sh lab.sh joins 10000000` も実行できます。 |
| [writers](workloads/writers.py) | 3 製品で 100 万件の先頭 8,000 行を複製し、版を 0 に戻します。1・2・4・8 接続で、同じ行または接続ごとに別の行を更新します。1 条件あたり 256 件の更新を均等に分担し、1 件ごとに確定します。予熱 2 周、測定 7 周の各条件で版を全件検算します。引数の 100 万件は複製元の規模です。 |
| [textscan](workloads/textscan.py) | 5 製品で [同じ長さの合成文](datasets/messages.py)を固定文と比較します。512 バイトの本文を含む 5 列をすべて取り出して CSV と照合します。数値列だけの集計と本文中の語句を探す集計を予熱 2 周、測定 20 周で比較します。10 万件と 100 万件に対応します。100 万件では CSV だけで約 1 GB を使い、Oracle の固定文と合成文は別々の表領域に置きます。 |
| [ducktext](workloads/ducktext.py) | DuckDB のみで固定文・先頭の番号だけを変えた文・合成文の 10 万件を比べます。作業用の永続 DB を専用の一時ディレクトリに作り、予熱 2 周、測定 12 周で検索順を巡回します。単独実行には `build` だけが必要です。 |

追加試験は記事の元表を更新しません。結合用の表、更新用の複製、本文比較用の表、一時 CSV は試験終了時に片付けます。途中で強制終了すると作業表が残ることがあります。

各コマンドは `out/` に JSON と Markdown を作ります。JSON の試料と集計値には予熱後の全周を残します。[集計処理](reports/study.py)は、周回の境界で周回番号・ホストの実時刻・ホストの単調時計・コンテナの実時刻を `marks_ns` に記録します。各時計の経過時間が正でない場合、またはどちらかの実時刻の経過が単調時計と 1 秒を超えてずれた場合に、読み取り試験では同じ周回を全製品・全条件から外して Markdown の中央値を再計算します。並行更新では中断時に再測定を求めます。時刻の検査で負荷の変動をすべて検知できるわけではありません。

## 混合負荷と書き込み量の比較

`benchmarks/` で以下を実行します。`all` や規模別の表は不要です。各回で新しい試験表を作り、終了時に片付けます。既存のデータを残したまま比較できます。書き込み量に別の作業が混ざらないように、この Compose プロジェクトで他の試験を同時に走らせないでください。

```sh
(
    set -eu
    trap 'sh lab.sh stop' EXIT
    sh lab.sh test
    sh lab.sh build
    sh lab.sh mixed
    sh lab.sh mixed
    sh lab.sh writecost
    sh lab.sh writecost reverse
)
```

- [mixed](workloads/mixed.py) は PostgreSQL で本文を同じ行と別表に置き、DuckDB では永続表に置きます。記事 10 万件で数値の取得、本文の取得、点数別集計、版の更新を組み合わせ、全応答と試験前後の全行を検算します。1 周 400 操作で読取率は 95%、80%、50%、10% です。全件集計だけを 6 回行う条件もあります。
- [writecost](workloads/writecost.py) は PostgreSQL、MySQL InnoDB と、クライアントに組み込んだ RocksDB で同じ 65,536 件を使います。4,096 件の上書きごとに、1 件ずつまたは 64 件ずつ同期確定した時間、書き込み量、主キー 512 件と範囲 16 本の取得時間を記録します。`reverse` で各周の確定単位の順を反転します。更新するキーと値の順序は保ちます。
- 書き込み量の観測にはコンテナから読み取れる cgroup v2 の `io.stat` が必要です。試験専用の PostgreSQL で CHECKPOINT、MySQL で対象表の FLUSH TABLES FOR EXPORT と UNLOCK TABLES、RocksDB で flush と整理完了待ちを行います。同期確定までの時間からこれらの処理を除き、書き込み量には含めます。[ホスト側](reports/container_io.py)で Compose を呼び出し、MySQL の管理者接続は試験用コンテナ内で行います。

予熱 1 周、測定 6 周です。各回の JSON と Markdown を `out/` に出力します。同じ試験の 2 回の JSON を実行順に指定すると[比較表](reports/paired.py)を再生成できます。下のファイル名は各コマンドが出力したパスに置き換えます。時計の不連続や周回の欠落があれば、該当する試行をやり直します。

```sh
python3 -B -m reports.paired out/mixed-first.json out/mixed-second.json
python3 -B -m reports.paired out/writecost-first.json out/writecost-reverse.json
```

SQL はドライバーと通信を含み、組み込み製品は同一プロセス内で測ります。書込倍率はコンテナの書き込み量を更新した値のバイト数で割った値です。ログ量の定義とデータの書き出し方は製品ごとに違います。

## 3 製品の更新試験と測定条件

記事は 10 万件です。主キーは 1〜100,000、公開状態は 1,000 の倍数だけ 1、点数は ID を 97 で割った余り、本文は ASCII 512 バイトです。主キーと公開状態に索引を設けます。統計の取得には PostgreSQL の ANALYZE、MySQL の ANALYZE TABLE、Oracle の DBMS_STATS（公開状態は 2 バケット指定）を使います。

1. READ COMMITTED の 2 接続で、未確定の変更が他方から見えないことと、同じ行の FOR UPDATE NOWAIT が競合することを検証します。期待するエラーは順に 55P03、3572、ORA-00054 です。更新の取消、確定後の可視性、古い版を条件とする更新が 0 件になること、削除の取消も検証します。
2. 接続済みのクライアントから、主キー 1 件の取得、連続 1,000 件の集計、公開状態別の件数と点数合計、1 行の版更新と COMMIT を実行します。毎回結果を検算します。試験前の版更新 1 回と予熱 2 回、測定 9 回で ID 42 の最終版は 12 になります。
3. DB の実行順を巡回し、各条件の 9 回の生データと中央値を記録します。キャッシュは破棄しません。計測範囲はクライアントの SQL 発行から結果取得または COMMIT の応答までです。接続、初期投入、統計取得、計画の表示、検算は計測外です。主キーと範囲のリテラルは反復ごとに変えます。
4. 各製品の EXPLAIN は推定計画です。MySQL では同じ表と集計で既定、IGNORE INDEX、FORCE INDEX を巡回し、別途 EXPLAIN ANALYZE の実測行数と経路も保存します。

通信、ドライバー、SQL の解析と計画再利用の差が時間に含まれます。各製品の統計、メモリ管理、ログ設定も異なります。単一クライアントでの予備測定です。高負荷の処理能力、電源断時の耐久性、製品の総合的な優劣は評価していません。
