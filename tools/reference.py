"""Independent DuckDB reference for Breakwater's grouped query."""

import json
import sys
from time import perf_counter

import duckdb


def identifier(name):
    return '"' + name.replace('"', '""') + '"'


def reference(path, group_by, sum_column, threads):
    with duckdb.connect(config={"threads": threads}) as connection:
        sql = f"""
            SELECT {identifier(group_by)}, count(*), sum({identifier(sum_column)})
            FROM read_parquet(?) GROUP BY 1 ORDER BY 1 NULLS FIRST
        """
        start = perf_counter()
        result = connection.execute(sql, [str(path)]).fetchall()
        elapsed_ms = (perf_counter() - start) * 1000
    return {
        "version": duckdb.__version__,
        "elapsed_ms": elapsed_ms,
        "groups": [dict(key=k, count=n, sum=s) for k, n, s in result],
    }


if __name__ == "__main__":
    path, group_by, sum_column, threads = sys.argv[1:]
    json.dump(reference(path, group_by, sum_column, int(threads)), sys.stdout)
