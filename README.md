# naxus-dbms

Naxus 製 DBMS の開発用リポジトリです。M29.0 の Native 入出力試験、M29.1.1 の保存形式の比較試験、GPU の予備試験、既存 DBMS の共通試験を実行できます。DBMS 本体は未実装です。

工程と完了条件は [Naxus 開発計画の M29 DBMS 節](../naxus-docs/ROADMAP.md#m29-dbms) で管理します。リンクは `naxus-docs` と `naxus-dbms` を隣に置いたローカル環境向けです。

## DBMS 性能比較基盤

リポジトリ直下で `sh benchmarks/lab.sh all` を実行すると、更新、再起動後の照合、集計、DB 内部時間の測定を行い、JSON と Markdown を `benchmarks/out/` に保存します。測定用の依存は `benchmarks/` にまとめ、技術調査用の `probes/` と分けています。

[Docker での再実行手順](benchmarks/README.md)に従い、PostgreSQL、MySQL、Oracle AI Database Free で同じ記事 10 万件を検証できます。2026-12-23 に各製品で 2 回、2 接続の更新競合、ロールバック、古い版による更新の拒否を確認し、正常停止と再起動の後に全行・全列が期待値と一致しました。

[集計比較](benchmarks/README.md#5-製品の集計比較)では ClickHouse と DuckDB を加え、5 製品で同じ記事の範囲集計、公開状態別の集計、点数別の GROUP BY を実行できます。

[規模別の集計比較](benchmarks/README.md#規模別の集計比較)では 10 万件、100 万件、1,000 万件の専用表を作り、同じ 4 種類の集計の通常応答と DB 内部時間を測ります。通常の `all` とは別に実行します。1,000 万件の検証には数十 GiB の空き容量を使います。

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

M29.1.2 のメモリ上の変換に先立ち、既存 DBMS の実測から Naxus で検証する課題を絞ります。保存形式は未選定です。M29.1 の目標は正常終了後に別プロセスから同じキーと値が読めることです。強制終了時の復旧と耐久性は M29.3 で検証します。
