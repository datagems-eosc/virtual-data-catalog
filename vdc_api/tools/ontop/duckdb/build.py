from pathlib import Path

import duckdb
from vdc_api.tools.S3.ontop_inputs import (
    S3_DIR,
    S3_INPUTS_FOLDER,
    upload_ontop_properties,
)


database_path = Path("/work/demo.duckdb")
sql_path = Path("/duckdb/build.sql")
temporary_path = database_path.with_name("demo.tmp.duckdb")
build_sql = sql_path.read_text()

database_path.parent.mkdir(parents=True, exist_ok=True)
temporary_path.unlink(missing_ok=True)

try:
    connection = duckdb.connect(str(temporary_path))
    try:
        connection.execute(build_sql)
    finally:
        connection.close()
    temporary_path.replace(database_path)
finally:
    temporary_path.unlink(missing_ok=True)

results_path = S3_DIR / S3_INPUTS_FOLDER / database_path.name
results_path.parent.mkdir(parents=True, exist_ok=True)
upload_ontop_properties(database_path.read_bytes(), database_path.name)
print(f"Uploaded DuckDB database to {results_path}")
