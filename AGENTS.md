# naxus-dbms

性能を回答する際は[保存済みの現行値と測定条件](../naxus-docs/development/dbms/sql-current-steps.md)と操作別の原票を先に参照します。同条件なら再測定せず、内訳や差は原票から集計します。条件が変わった場合は影響範囲を測り直し、naxus-docs の現行値・条件・原票を更新します。旧条件の記録も区別して残します。未計測の項目は明示し、現状照会だけで測定を開始しません。

性能改善の前に、対象操作の現行実装で遅延の原因を特定します。同条件の計測記録を活用し、適用条件・変更前後の観測値を残します。

DBMS の性能改善は対象操作を1つ選び、原因を確認した改善を3件ずつまとめて適用します。3件ごとに関連する機能試験と対象操作の簡易測定を行い、結果を保存して次の3件へ進みます。3件の差は組全体の結果として扱い、悪化や失敗があれば切り分けます。サーバー SQL は [簡易測定](benchmarks/README.md#対象操作の簡易測定)の `--quick 操作名` で前後を比較します。毎回の全件試験、全操作の交互測定と一括測定は行いません。工程の最終確認時または正式採用を判断するときに `mise run test` と [一括測定](benchmarks/README.md#工程ごとの一括測定)を実行し、組み込み KV・組み込み SQL・サーバー SQL の全操作をそれぞれ前工程、PostgreSQL と照合します。ほかの高負荷試験と重ねず、成功・中断・欠測・未達と再現手順を naxus-docs に残します。別方式や一部操作の改善で代用しません。正式採用には操作ごとに PostgreSQL 同等以上が必要です。

開始・再開時は [技術課題一覧](https://github.com/naxus-lang/naxus-docs/blob/main/issues/README.md)（隣接時は `../naxus-docs/issues/README.md`）から関連課題だけを確認し、通常検索から archive を除外します。解決時は [並行作業の手順](https://github.com/naxus-lang/naxus-docs/blob/main/development/parallel.md)に従い、同じ作業で終了日と検証根拠を記録します。naxus-docs 直下で `python3 scripts/issues.py sync` を実行して archive へ移し、参照を更新して `python3 scripts/check-links.py` で確認します。

機能や境界を変更する時は [領域別のレビュー基準](https://github.com/naxus-lang/naxus-docs/blob/main/architecture/README.md)（隣接時は `../naxus-docs/architecture/README.md`）から担当領域だけを確認します。構成比較は [naxus-architecture-review](https://github.com/naxus-lang/naxus-docs/blob/main/.agents/skills/naxus-architecture-review/SKILL.md)、防御設計・依存照合は [naxus-security-review](https://github.com/naxus-lang/naxus-docs/blob/main/.agents/skills/naxus-security-review/SKILL.md) を使います。進行中の実装は次の区切りで参照します。
