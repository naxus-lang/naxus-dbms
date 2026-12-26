# DBMS 性能比較基盤

同じ記事に対する読み書き、更新の競合、再起動後の内容を PostgreSQL、MySQL、Oracle AI Database Free で確認します。検索では、公開状態に一致する件数を変え、索引を使う計画と全表を読む計画の選択を調べます。

分析用の集計では ClickHouse と DuckDB を加えて 5 製品で比較します。トランザクションと更新競合の試験は従来の 3 製品が対象です。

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
