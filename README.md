# naxus-dbms

Naxus 製 DBMS の開発用リポジトリです。M29.1.3 でバイナリのキーと値を新しいファイルに保存し、別プロセスから全件または指定したキーの値を読み戻せるようになりました。更新・削除、障害復旧、サーバーは未実装です。

工程と完了条件は [Naxus 開発計画の M29 DBMS 節](../naxus-docs/ROADMAP.md#m29-dbms) で管理します。リンクは `naxus-docs` と `naxus-dbms` を隣に置いたローカル環境向けです。

## M29.1.2 キーと値の変換

[変換処理](codec/src/kv-copy.nx)を Native で実装しました。比較相手が同じ入力を独立に生成できるように、PostgreSQL のバイナリ COPY のうち、キーと値がともに `bytea` の 2 列を扱います。製品用のディスク形式は未決定です。[PostgreSQL との違いと試験結果](../naxus-docs/development/dbms/kv-copy.md)を参照してください。

- `encode` はバイト列と[各キー・値の位置と長さ](codec/src/kv-span.nx)を受け取ります。出力には空のリストを指定します。全件を検査した後で出力を始めます。`decode` は末尾まで検査した後に位置と長さの一覧を置き換えます。どちらも入力が不正なら `false` を返し、既存の出力を変更しません。
- `find` はキーが一致した行の番号を返し、見つからない場合や無効な参照には `-1` を返します。`copyValue` は指定した行の値だけを空の出力先へコピーします。入力は利用中に変更せず、別の入力に替えるときは呼び出し側が新しい正の世代番号を割り当てます。同じ番号の誤用を自動検出する機能はありません。
- API の版は引数で指定し、現在は 1 だけを受け付けます。COPY のフラグと拡張長はともに 0 とします。キーは 1〜256 バイトで重複不可、値は 0〜65,536 バイトです。NULL は不可です。1 回の変換は最大 256 件、ヘッダーと終端を含めて 1 MiB までです。これらは今回の検証範囲です。

macOS arm64、Python 3.9 以降、開発 SDK（`719bbc9`）でリポジトリ直下から実行します。最初のコマンドは [Native 単体試験](codec/src/kv-copy.test.nx)、Debug・Release のビルド、[独立した期待値との照合](codec/check.py)を行います。測定は Release を使い、結果は `codec/out/timing.csv` と `codec/out/rss.csv` に上書きします。

```sh
python3 -B codec/check.py .work/sdk
python3 -B codec/measure.py
python3 -B codec/measure.py --report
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
    python3 -B ../codec/check.py ../.work/sdk --postgres
)
```

[試験用の実行ファイル](codec/src/main.nx)は一時ディレクトリで入力と検算用の出力を受け渡します。ファイル操作とプロセス起動は[変換時間の測定](codec/measure.py)から除外します。

## M29.1.3 ファイルの新規作成と再読込

[ファイルの読み込みと保存準備](codec/src/kv-files.nx)と[コマンド](codec/src/main.nx)は前節の変換処理を使います。1 ファイルは最大 256 件、合計 1 MiB です。macOS arm64 でリポジトリ直下から実行します。

```sh
python3 -B codec/check_files.py .work/sdk
python3 -B codec/measure_files.py
python3 -B codec/measure_files.py --report
```

[ファイル試験](codec/check_files.py)は通常の SDK で別プロセスでの復元、名前付きパイプでの分割読み込み、既存ファイルの保護、同じパスへの同時保存を確認します。次に一時ディレクトリに SDK と試験対象をコピーし、[試験用の I/O](codec/tests/io_test.h)で読み込み・書き込み・close の失敗を再現します。元の SDK は変更しません。PostgreSQL とも照合する場合は前節の Compose 手順の最後の Python コマンドを `python3 -B ../codec/check_files.py ../.work/sdk --postgres` に替えてください。

[保存と再読込の測定](codec/measure_files.py)は上の試験で作った Release 実行ファイルを使います。毎回別のプロセスを起動し、実行時間とピーク RSS を別々に測定します。`codec/out/files-timing.csv` と `codec/out/files-rss.csv` は再測定時に上書きされます。[検証結果と測定範囲](../naxus-docs/development/dbms/kv-files.md)を参照してください。

1 MiB の入力で、読み込んだ配列を毎回参照する版と、有効範囲を一度だけ `Slice<u8>` で渡す版を比較できます。変更前のソースを一時ディレクトリに展開し、同じ SDK でビルドします。保存・再読込とも各版を 2 回ずつ予熱し、実行順を交互に入れ替えて 12 組ずつ測ります。再集計には `codec/out/files-compare.csv` を使用します。

```sh
(
    set -eu
    baseline=$(mktemp -d)
    git archive a5599cf codec | tar -x -C "$baseline"
    sdk="$PWD/.work/sdk"
    (cd "$baseline/codec" && "$sdk/bin/naxus" build --release)
    python3 -B codec/measure_files.py --compare "$baseline/codec/out/release/kv-copy"
    python3 -B codec/measure_files.py --compare-report
)
```

### 2 件を保存する例

試験後、次の例をリポジトリ直下から実行できます。作成した一時ディレクトリのパスを最初に表示します。

```sh
(
    set -eu
    exe="$PWD/codec/out/release/kv-copy"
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

## DBMS 性能比較基盤

リポジトリ直下で `sh benchmarks/lab.sh all` を実行すると、更新、再起動後の照合、集計、DB 内部時間の測定を行い、JSON と Markdown を `benchmarks/out/` に保存します。測定用の依存は `benchmarks/` にまとめ、技術調査用の `probes/` と分けています。

[Docker での再実行手順](benchmarks/README.md)に従い、PostgreSQL、MySQL、Oracle AI Database Free で同じ記事 10 万件を検証できます。2026-12-23 に各製品で 2 回、2 接続の更新競合、ロールバック、古い版による更新の拒否を確認し、正常停止と再起動の後に全行・全列が期待値と一致しました。

[集計比較](benchmarks/README.md#5-製品の集計比較)では ClickHouse と DuckDB を加え、5 製品で同じ記事の範囲集計、公開状態別の集計、点数別の GROUP BY を実行できます。

[規模別の集計比較](benchmarks/README.md#規模別の集計比較)では 10 万件、100 万件、1,000 万件の専用表を作り、同じ 4 種類の集計の通常応答と DB 内部時間を測ります。通常の `all` とは別に実行します。1,000 万件の検証には数十 GiB の空き容量を使います。

[結合・並行更新・本文検索の比較](benchmarks/README.md#結合並行更新本文検索の比較)では、結合前に集計する効果、複数接続で更新先を分ける効果、同じ長さの本文で重複が減ったときの検索時間を調べます。

[混合負荷と書き込み量の比較](benchmarks/README.md#混合負荷と書き込み量の比較)では、本文の置き場所と読み書きの割合を変えます。別の試験で PostgreSQL、MySQL InnoDB、RocksDB の更新を 1 件ずつ、または 64 件ずつ同期確定し、検索時間と書き込み量を測ります。

## 入出力試験

macOS arm64、Python 3、Xcode Command Line Tools と Naxus 製開発 SDK を使用します。リポジトリ直下で SDK のルートを指定します。

```sh
python3 -B probes/io/check.py .work/sdk
```

別の環境では `.work/sdk` を開発 SDK のパスに置き換えてください。SDK は Git 管理外です。作成方法は隣の [ワークスペース手順](../naxus/README.ja.md#naxus-製開発版のワークスペース) を参照してください。

[試験プログラム](probes/io/src/main.nx)は `@naxus/io` で入力を新規ファイルへコピーします。[実行スクリプト](probes/io/check.py)が SDK の確認、型検査、Debug・Release ビルドを行い、各入力を個別の一時ディレクトリで検証します。0、1、4095、4096、4097、12289 バイトの全件で終了コードとバイト列の一致を確認します。4096 は現在の読込バッファの長さです。DB のページサイズは未定です。

## 保存形式の比較試験

Python 3.9 以降を使用します。次の順で実行してください。

```sh
python3 -B probes/layout/check.py .work/sdk
python3 -B probes/layout/space.py
```

[check.py](probes/layout/check.py) が同じ入力から連続形式と 4・8・16 KiB のページ形式を生成します。Native のコピー処理で新規保存し、別プロセスの [Naxus 検証プログラム](probes/layout/src/main.nx) が全件を復元して、元のキーと値から別形式で作った期待値と照合します。終了コード 2 は構造不正、3 は期待値との不一致です。値の 1 バイトだけを変えた例は、両形式とも期待値との照合で初めて検出できます。

[space.py](probes/layout/space.py) は初期配置の空き領域を変え、1 件の更新が他のページに影響せず収まるかを調べます。先に生成した Debug・Release の両方を使います。ファイル長と再配置による差分を調べる試験です。実機の部分書込量や DBMS の処理速度は測定しません。

## PostgreSQL のバイナリ COPY を使った復号試験

[Naxus Native の検証プログラム](probes/decode/src/main.nx)で、同じ入力から数値 2 列だけを復元する場合、本文の位置と長さも保持する場合、本文を独立した領域にコピーする場合を比較します。M29.1.2 に向けた小規模な試験です。製品の保存形式は未決定です。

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
    python3 -B probes/decode/check.py .work/sdk --postgres
)
```

[試験スクリプト](probes/decode/check.py)はオプションを付けずに実行すると Docker を使いません。`--postgres` では、専用の PostgreSQL で定数の SELECT から 3 列と 2 列の COPY を生成します。表の作成・更新は行いません。いずれも Debug・Release で既知の入力、往復変換、数値列の抽出、途中切断や長さの異常を確認します。

```sh
python3 -B probes/decode/check.py .work/sdk --bench
python3 -B probes/decode/report.py RUN_ID
```

`--bench` は正しさの検査後、Release で 2 試行の実行時間と別走行のピーク RSS を記録します。RUN_ID は各試行の最後に出る共通の数値です。[集計スクリプト](probes/decode/report.py)は `probes/decode/out/` の `samples-RUN_ID-1.csv`、`samples-RUN_ID-2.csv` と同じ番号の `rss` ファイルを検査し、集計表を出力します。

試験範囲はヘッダー拡張・フラグ・NULL を含まない `(int4, int4, bytea)` の 4,096 バイト以内です。出力先のバイト列を入力と独立に照合します。復号ループの計測には構造検査と数値列の検算を含め、プロセス起動、ファイル入出力、再符号化は含めません。入力全体がメモリにあり、圧縮、文字列解析、永続化は扱いません。

## 1,000 万件までの Native 復号試験

macOS arm64 で同じ開発 SDK を使います。Docker は不要です。`--bench` を省くと Debug・Release の検算だけを実行します。実測では最大で約 3.2 GiB の常駐メモリを使いました。

```sh
python3 -B probes/decode-scale/check.py .work/sdk --bench
python3 -B probes/decode-scale/report.py
```

[Native 側](probes/decode-scale/src/main.nx)で 128 バイトの行を 10 万、100 万、1,000 万件生成します。前節と同じ列型で本文は 106 バイトです。行の境界を一定にし、ストリームのヘッダーと終端を省いています。数値だけを取り出す場合、本文の位置も保持する場合、本文までコピーする場合で、順次と無作為の全件走査を比べます。出力領域は 256 行ごとに再利用します。

[実行手順](probes/decode-scale/check.py)では入力の代表例を Python の `struct.pack` と照合し、65,537 件で長さの破損、範囲外の行、再利用後の古い参照を検査します。Release の全件照合と予熱を済ませ、疑似端末に届く開始・終了の出力間を計時します。別起動で `/usr/bin/time -l` の最大 RSS を記録します。`probes/decode-scale/out/` の `samples.csv` と `memory.csv` は再測定時に上書きします。[再集計](probes/decode-scale/report.py)では 216 件の時間と 9 件のメモリ測定に欠落や重複がないことを確認します。リストの拡張回数は SDK の容量規則からの推計です。

## 行検索と列走査の比較

```sh
python3 -B probes/search/check.py .work/sdk
```

[Native 試験](probes/search/src/main.nx)は同じ整数 8 列の表を行順、列順、128 行ごとの列順にメモリ上に配置します。主キーの逐次検索・二分探索、位置が既知の行の取得、単一列集計、条件付き集計、全列走査を区別します。[実行スクリプト](probes/search/check.py)で独立した期待値と照合し、Release の計測結果を `probes/search/out/samples.csv` に出力します。起動とデータ生成は計測から除外します。ファイルからの検索や索引の性能は未測定です。

## 主キー索引を共通にしたファイル配置の比較

次の順で実行します。最後の試験は最初の試験でビルドした Release バイナリを使用します。

```sh
python3 -B probes/disk/check.py .work/sdk
python3 -B probes/disk/report.py
python3 -B probes/disk/reuse.py
```

[check.py](probes/disk/check.py) は 8,192 行の合成データを一時ディレクトリに作ります。行全体をまとめる方式、数値 4 列をまとめて本文から分離する方式、数値を列ごとに分ける方式を比較します。初期状態と更新・削除後に、主キー検索、本文を省いた取得、単一列集計、条件付き集計を検算します。更新後は別プロセスの [Naxus 検証プログラム](probes/disk/src/main.nx)でも索引と全行を照合します。

[reuse.py](probes/disk/reuse.py) は行形式で本文の拡大と復元を 8 回繰り返し、移動先を末尾に限る場合と、既存ページの空きを再利用する場合を比較します。論理データを毎回元に戻し、ファイル長と書込量の変化を調べます。

位置指定の読み書きには [Python の試験用実装](probes/disk/layout.py)を使います。時間には Python の処理が含まれます。バイト数は `pread` と `pwrite` の転送量です。主キー索引はメモリ上に置き、OS キャッシュの破棄や永続化の同期は行いません。結果は `probes/disk/out/` の `disk.csv`、`summary.csv`、`reuse.csv` に出力します。

## Apple Silicon での GPU 予備試験

Metal デバイスを利用できる macOS arm64 で実行します。合成データだけを使用します。

```sh
sh probes/gpu/run.sh build
python3 -B probes/gpu/pages.py
sh probes/gpu/run.sh measure
sh probes/gpu/run.sh report
```

- [ページ読込](probes/gpu/pages.mm)では、上記の 36 条件で更新・削除したファイルを再生成します。GPU が索引とページから数値を読み、CPU が件数、金額、カウンター、条件付き金額を合計し、Python の期待値と照合します。
- [列集計](probes/gpu/aggregate.mm)では、CPU 単独、CPU 並列、Metal の共有バッファを再利用する場合、毎回入力をコピーする場合の時間を比較します。条件付き集計では CPU の NEON 命令を使います。金額は 100 万未満の非負整数で、部分和の上限を試験データに合わせています。
- [結合順序](probes/gpu/plans.mm)では、先頭の表を固定し、残る 5〜10 表を並べるコストを合成統計から計算します。CPU と GPU の全探索、CPU で部分集合の結果を再利用する動的計画法を比較します。実際の結合処理は含みません。

`measure` は各試験を 3 回起動し、`probes/gpu/out/` に CSV を保存します。`report` は [集計結果](probes/gpu/aggregate.py)と[計画のコスト](probes/gpu/plans.py)を Python で独立に検算し、中央値をマイクロ秒で表示します。GPU の応答時間は命令の準備、完了待ち、CPU での最終集計を含みます。ファイル読込、初回コンパイル、バッファ確保は計測外です。

## M29.1.1 の検証結果

2026-12-23 に Apple M4、macOS arm64、Apple clang 21.0.0、Naxus 製開発 SDK（`naxus` の `719bbc9`）で確認しました。

- 入出力 12 件が成功し、ファイル配置 36 条件で更新・削除後の再読込に Debug・Release の両方で成功しました。破損例 34 件は期待値との照合を含めて検出しました。Metal によるページ読込でも 144 項目が一致しました。
- 8 KiB ページ、初期充填率の上限 90%、本文 768〜3,072 バイトの例では、本文を含む 1 件の取得が行形式で 1 ページ、本文分離で 2 ページ、列別で 5 ページでした。金額 1 列の合計に必要な読込量は順に 20,488、128、32 KiB でした。
- 16,777,216 行の分類 7 の金額合計は、NEON を使う並列 CPU で 1.26 ms、共有バッファを再利用する GPU で 1.88 ms、毎回コピーする GPU で 5.07 ms でした。結合順序 3,628,800 通りの全探索では並列 CPU が 11.45 ms、GPU が 7.56 ms でした。同じ合成コストモデルで CPU の動的計画法は 6.90 µs で同じ最小コストを求めました。

これらは合成データの予備試験です。製品の保存方式と GPU を使う条件は未決定です。

## 次の工程

M29.1.4 では追加・上書き・削除の結果を別の新規ファイルに保存し、再起動後の全件と旧ファイルの内容を検証します。保存形式と索引の候補は[比較結果と推奨範囲](../naxus-docs/development/dbms/decisions.md)を参照してください。強制終了時の復旧と耐久性は M29.3 で検証します。
