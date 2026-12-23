"""Driver registration. Unimplemented engines never produce measurements."""


def registered(analytics):
    from .postgresql import PostgreSQL
    from .mysql import MySQL
    from .oracle import Oracle

    engines = [PostgreSQL, MySQL, Oracle]
    if analytics:
        from .clickhouse import ClickHouse
        from .duckdb import DuckDB
        engines.extend((ClickHouse, DuckDB))
    return engines
