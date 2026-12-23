from contextlib import contextmanager
import os
import secrets

import mysql.connector

from datasets.articles import check
from drivers.base import Relational


DIGITS = "(" + " UNION ALL ".join(f"SELECT {n} d" for n in range(10)) + ")"


class MySQL(Relational):
    name = "mysql"
    connection_error = lock_error = mysql.connector.Error
    session_sql = ("SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED",
                   "SET SESSION innodb_lock_wait_timeout = 3")
    settings_sql = """SHOW SESSION VARIABLES WHERE Variable_name IN
        ('version','transaction_isolation','innodb_flush_log_at_trx_commit',
         'sync_binlog','log_bin','innodb_page_size','innodb_buffer_pool_size')"""
    source = f"""SELECT a.d+10*b.d+100*c.d+1000*d.d+10000*e.d+1 AS n
                 FROM {DIGITS} a, {DIGITS} b, {DIGITS} c, {DIGITS} d, {DIGITS} e"""
    suffix = " ENGINE=InnoDB"
    explain = "EXPLAIN FORMAT=TREE "
    method = "SYSDATE(6) around server-side cursor OPEN, materialized (us)"

    def connect(self, admin=False):
        return mysql.connector.connect(host="mysql", user="lab", database="lab",
                                       password=os.environ["LAB_MY"], connection_timeout=5)

    def check_conflict(self, exc):
        check(exc.errno, 3572)
        return exc.errno

    def analyze(self):
        check(self.read(f"ANALYZE TABLE {self.table}")[-1][-1], "OK")

    def actual_plan(self, sql):
        return self.read("EXPLAIN ANALYZE " + sql)

    def variants(self, sql):
        return {
            "default": sql,
            "scan": sql.replace(" WHERE ", f" IGNORE INDEX (idx_{self.table}) WHERE "),
            "index": sql.replace(" WHERE ", f" FORCE INDEX (idx_{self.table}) WHERE "),
        }

    def prepare_timer(self, stack, cases):
        self.timer = stack.enter_context(mysql_cursors(self.cur, cases))

    def internal(self, sql, expected):
        return mysql_timer(self.timer, sql, expected)


@contextmanager
def mysql_cursors(cur, cases):
    # MySQL materializes the query result when the cursor opens. Fetch and
    # transfer it only after stopping the clock. Own only these lab routines.
    procedures = {}
    try:
        for sql, expected in cases.values():
            name = "nx_measure_" + secrets.token_hex(10)
            cols = [f"v{i}" for i in range(len(expected[0]))]
            cur.execute(f"""
                CREATE PROCEDURE {name}() READS SQL DATA SQL SECURITY INVOKER
                BEGIN
                  DECLARE started DATETIME(6);
                  DECLARE elapsed BIGINT;
                  DECLARE finished BOOLEAN DEFAULT FALSE;
                  DECLARE payload LONGTEXT DEFAULT '';
                  {' '.join('DECLARE '+x+' BIGINT;' for x in cols)}
                  DECLARE data_rows CURSOR FOR {sql};
                  DECLARE CONTINUE HANDLER FOR NOT FOUND SET finished = TRUE;
                  SET started = SYSDATE(6);
                  OPEN data_rows;
                  SET elapsed = TIMESTAMPDIFF(MICROSECOND, started, SYSDATE(6));
                  receive_rows: LOOP
                    FETCH data_rows INTO {', '.join(cols)};
                    IF finished THEN LEAVE receive_rows; END IF;
                    SET payload = CONCAT(payload, CONCAT_WS(',', {', '.join(cols)}), ';');
                  END LOOP;
                  CLOSE data_rows;
                  SELECT elapsed, payload;
                END""")
            procedures[sql] = name
        yield cur, procedures
    finally:
        for name in procedures.values():
            cur.execute(f"DROP PROCEDURE {name}")


def mysql_timer(handle, sql, expected):
    cur, procedures = handle
    cur.execute(f"CALL {procedures[sql]}()")
    [(elapsed, payload)] = cur.fetchall()
    while cur.nextset():
        if cur.with_rows:
            raise ValueError("Unexpected additional MySQL result")
    result = [tuple(map(int, row.split(","))) for row in payload.rstrip(";").split(";")]
    check(result, expected)
    return elapsed * 1000
