# vdc-api

Virtual Data Catalog API (WP5)

The official documentation is available at: https://datagems-eosc.github.io/virtual-data-catalog/latest/

## 1. Getting started with your project

### Prerequisites

**Git LFS** is required to pull large files from the repository. Install it before cloning:

```bash
# macOS
brew install git-lfs

# Linux (Ubuntu/Debian)
sudo apt-get install git-lfs

# Then initialize Git LFS
git lfs install
git lfs pull
```

### Set Up Your Development Environment

#### Linux/macOS

If you do not have `uv` installed, you can install it with

```bash
curl -LsSf https://astral.sh/uv/install.sh | sh
```
After executing the command above, you will need to restart your shell.

`uv` is a python package similar to `poetry`.

Then, install the environment and the pre-commit hooks with

```bash
make install
```

This will also generate your `uv.lock` file

#### Windows

If you do not have `uv` installed, you can install it with

```bash
powershell -ExecutionPolicy ByPass -c "irm https://astral.sh/uv/install.ps1 | iex"
```
Or following the instructions [here](docs.astral.sh/uv/getting-started/installation/#installation-methods).

After executing the command above, you will need to restart your shell.

`uv` is a python package similar to `poetry`.

Then, install the environment and the pre-commit hooks with

```bash
uv sync
uv run pre-commit install
```

This will also generate your `uv.lock` file

## API Usage Examples

The dataset endpoint requires a bearer token and a dataset ID in the URL path.

Get API status:

```bash
curl -X GET "http://localhost:5002/api/v1"
```

Add a dataset to DuckDB and generate the mappings if status is ready:

```bash
curl -X POST "http://localhost:5002/api/v1/dataset/<dataset_id>" \
	-H "accept: application/json" \
	-H "Authorization: Bearer $TOKEN"
```

Open Swagger UI:

```bash
open "http://localhost:5002/api/v1/swagger"
```

## API Usage Examples
The API is available at:
https://datagems-dev.scayle.es/vdc/api/v1

You can interact with it using curl commands, going into the `tests` folder:

```bash
cd tests
```

For full request/response walkthroughs, see [API_USAGE.md](API_USAGE.md).

Example assets are organized under:
- `tests/register`

Primary endpoint URLs (grouped):

- **Dataset lifecycle**
    - `https://datagems-dev.scayle.es/vdc/api/v1/dataset` — Register datasets to Ontop.

---

## Running the API Locally
You can run the full stack with Docker Compose.

### Docker Compose

Start all services:

```bash
docker-compose up -d --build
```

Check service status:

```bash
docker-compose ps -a
```

Follow API logs:

```bash
docker-compose logs -f api
```

Stop services (keep data):

```bash
docker-compose down
```

Build and upload the DuckDB database:

```bash
RESULTS_DIR=/path/to/s3-mounted/data-model-management \
docker-compose run --rm duckdb-build
```

`RESULTS_DIR` is a host directory. Use your S3-backed mount for shared storage
or a local directory for testing. The builder creates
`$RESULTS_DIR/$RESULTS_FOLDER` (default folder: `ontop-inputs`), writes
`demo.duckdb` there, and keeps a runtime copy in the Docker-managed
`duckdb_data` volume for Ontop.

The default `vdc_api/tools/ontop/duckdb/build.sql` initializes the catalog on
first start. Subsequent starts reuse the database in the volume. Set
`DUCKDB_REBUILD=1` for the build command to recreate it from `build.sql` and
clear the registered views.

The dataset endpoint creates a view for each Croissant FileObject in a schema
named after the dataset ID. It accepts both Croissant JSON-LD and MoMa's
`nodes` and `edges` representation. It uses the FileObject's `name` for the view name,
falling back to the last part of its `@id` or the file basename. It reads CSV and JSON files from
`contentUrl`, and uses the FileObject name as the table name in PostgreSQL's
`public` schema. PostgreSQL connections use `contentUrl` as a libpq connection
string. Supply passwords through the runtime PostgreSQL configuration because
the view definition stores the connection string.

The API and Ontop both need access to the data sources. For per-connection
settings such as [S3 credentials](https://duckdb.org/docs/current/core_extensions/httpfs/s3api),
put executable SQL in `vdc_api/tools/ontop/duckdb/session_init.sql`, set
`DUCKDB_SESSION_INIT_SQL_FILE=/duckdb/session_init.sql` in the API's
environment, and append `;session_init_sql_file=/duckdb/session_init.sql`
to `jdbc.url` in `ontop.properties`. Restart Ontop after registration or
rebuilding to reopen the updated database.

```bash
docker-compose restart ontop
```

### Test one CSV locally

With Docker running, run these commands from the repo root. The Compose
override starts DuckDB and Ontop locally and uses a two-row CSV from
`tests/smoke`.

```bash
export RESULTS_DIR="$(mktemp -d "$PWD/.vdc-smoke.XXXXXX")"
export VDC_SMOKE_PORT=18082
docker-compose -p vdc-csv-smoke -f docker-compose.yml -f tests/smoke/compose.yml up -d ontop
```

Query Ontop after it starts. The expected `rows` value is `2`.

```bash
curl --retry 40 --retry-all-errors --retry-delay 3 --max-time 10 -fsSG \
  "http://127.0.0.1:$VDC_SMOKE_PORT/sparql" \
  -H 'Accept: application/sparql-results+json' \
  --data-urlencode 'query=SELECT (COUNT(?row) AS ?rows) WHERE {
    ?row a <http://example.com/SmokeRow> .
  }'
```

Stop the smoke-test project and remove its Docker volume when done.

```bash
docker-compose -p vdc-csv-smoke -f docker-compose.yml -f tests/smoke/compose.yml down -v
```

To repeat the test with your own CSV, run `down` first, then set `VDC_SMOKE_CSV`
to the file's absolute path before running `up`. The mapping uses `stations`
as a unique, non-null key. If your key has a different name, change the subject
template in `tests/smoke/mapping.ttl`. Compare the result with your CSV's data
row count.

## Services And Endpoints

When the Docker Compose stack is running, the following services are available:

| Service | Purpose | Host endpoint |
| --- | --- | --- |
| `api` | FastAPI service | `http://localhost:5002` |
| `ontop` | Ontop SPARQL endpoint | `http://localhost:8080/sparql` (default, configurable via `SERVER_PORT`) |
| `ontop` | Ontop application root | `http://localhost:8080` (default, configurable via `SERVER_PORT`) |
| `duckdb-build` | One-shot job that builds the DuckDB database and writes it to S3-mounted storage | No public endpoint |

Main API endpoints:

| Method | Endpoint | Description |
| --- | --- | --- |
| `GET` | `http://localhost:5002/api/v1` | API health/info |
| `POST` | `http://localhost:5002/api/v1/dataset/{dataset_id}` | Add dataset (requires Bearer token) |
| `GET` | `http://localhost:5002/api/v1/swagger` | Swagger UI |
