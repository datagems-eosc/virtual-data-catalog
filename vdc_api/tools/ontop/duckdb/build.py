import os
from pathlib import Path

import duckdb
from filelock import FileLock
from vdc_api.tools.S3.ontop_inputs import (
    S3_DIR,
    S3_INPUTS_FOLDER,
    upload_ontop_properties,
)


database_path = Path("/work/demo.duckdb")
sql_path = Path("/duckdb/build.sql")
temporary_path = database_path.with_name("demo.tmp.duckdb")


def build_database():
    if database_path.exists() and os.getenv("DUCKDB_REBUILD") != "1":
        print(f"Using existing DuckDB database at {database_path}")
        return

    build_sql = sql_path.read_text()
    temporary_path.unlink(missing_ok=True)
    try:
        with duckdb.connect(str(temporary_path)) as connection:
            connection.execute(build_sql)
        results_path = S3_DIR / S3_INPUTS_FOLDER / database_path.name
        results_path.parent.mkdir(parents=True, exist_ok=True)
        upload_ontop_properties(temporary_path.read_bytes(), database_path.name)
        temporary_path.replace(database_path)
    finally:
        temporary_path.unlink(missing_ok=True)

    print(f"Uploaded DuckDB database to {results_path}")


if __name__ == "__main__":
    database_path.parent.mkdir(parents=True, exist_ok=True)
    with FileLock(str(database_path) + ".lock"):
        build_database()
