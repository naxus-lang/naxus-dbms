import os
import re

import oracledb

from datasets.articles import N, check
from drivers.base import Relational


class Oracle(Relational):
    name = "oracle"
    connection_error = lock_error = oracledb.Error
    ping = "SELECT 1 FROM dual"
    session_sql = ("ALTER SESSION SET ISOLATION_LEVEL = READ COMMITTED",)
    settings_sql = """SELECT name, value FROM v$parameter WHERE name IN
        ('commit_wait','commit_logging','db_block_size','sga_target','cpu_count')
        UNION ALL SELECT 'version', banner_full FROM v$version
        UNION ALL SELECT 'log_mode', log_mode FROM v$database"""
    source = f"SELECT level AS n FROM dual CONNECT BY level <= {N}"
    body_type = "VARCHAR2"
    method = "PL/SQL SYSTIMESTAMP, open through bulk fetch and close (us)"

    def connect(self, admin=False):
        conn = oracledb.connect(user="system" if admin else "nxlab",
                                password=os.environ["LAB_ORA" if admin else "LAB_APP"],
                                dsn="oracle:1521/FREEPDB1", tcp_connect_timeout=5)
        conn.call_timeout = 60000
        return conn

    def initialize(self, cur):
        cur.execute("SELECT 1 FROM dba_tablespaces WHERE tablespace_name='NXLAB'")
        if not cur.fetchall():
            cur.execute("""CREATE TABLESPACE nxlab DATAFILE
                '/opt/oracle/oradata/FREE/FREEPDB1/nxlab01.dbf'
                SIZE 128M AUTOEXTEND ON NEXT 64M MAXSIZE 1G""")
        cur.execute("SELECT username FROM all_users WHERE username = 'NXLAB'")
        if not cur.fetchall():
            pw = os.environ["LAB_APP"]
            if not re.fullmatch(r"[a-zA-Z0-9]+", pw):
                raise ValueError("Unexpected local password format")
            cur.execute(f'CREATE USER nxlab IDENTIFIED BY "{pw}" DEFAULT TABLESPACE nxlab QUOTA 1G ON nxlab')
            cur.execute("GRANT CREATE SESSION, CREATE TABLE TO nxlab")

    def check_conflict(self, exc):
        check(exc.args[0].code, 54)
        return exc.args[0].code

    def analyze(self):
        self.cur.execute(f"""BEGIN DBMS_STATS.GATHER_TABLE_STATS(USER, '{self.table.upper()}',
            method_opt => 'FOR ALL COLUMNS SIZE 1 FOR COLUMNS SIZE 2 published'); END;""")

    def plan(self, sql):
        self.cur.execute("EXPLAIN PLAN FOR " + sql)
        return self.read("SELECT plan_table_output FROM TABLE(DBMS_XPLAN.DISPLAY())")

    def internal(self, sql, expected):
        cur = self.cur
        # The four workloads return integer columns. Copy the arrays to bind
        # variables after the server clock has stopped, then check every value.
        cols = [f"v{i}" for i in range(len(expected[0]))]
        outputs = {x: cur.arrayvar(int, len(expected)) for x in cols}
        elapsed = cur.var(int)
        cur.execute(f"""
            DECLARE
              CURSOR data_rows IS {sql};
              TYPE nums IS TABLE OF NUMBER INDEX BY BINARY_INTEGER;
              {' '.join(x+' nums;' for x in cols)}
              t0 TIMESTAMP(9) WITH TIME ZONE;
              delta INTERVAL DAY TO SECOND(9);
            BEGIN
              t0 := SYSTIMESTAMP;
              OPEN data_rows;
              FETCH data_rows BULK COLLECT INTO {', '.join(cols)};
              CLOSE data_rows;
              delta := SYSTIMESTAMP - t0;
              :us := (EXTRACT(DAY FROM delta)*86400 + EXTRACT(HOUR FROM delta)*3600
                    + EXTRACT(MINUTE FROM delta)*60 + EXTRACT(SECOND FROM delta))*1000000;
              {' '.join(':'+x+' := '+x+';' for x in cols)}
            END;""", us=elapsed, **outputs)
        check(list(zip(*(x.getvalue() for x in outputs.values()), strict=True)), expected)
        return elapsed.getvalue() * 1000
