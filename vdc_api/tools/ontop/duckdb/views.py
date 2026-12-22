import json
import os
import shutil
from pathlib import Path, PurePosixPath
from tempfile import TemporaryDirectory
from urllib.parse import unquote, urlsplit, urlunsplit

import duckdb
from filelock import FileLock
from rdflib import Graph, Namespace, RDF, URIRef

from vdc_api.tools.croissant import as_croissant


CROISSANT = Namespace("http://mlcommons.org/croissant/")
SCHEMA = Namespace("https://schema.org/")
SCHEMA_HTTP = Namespace("http://schema.org/")


def quote_identifier(value: str) -> str:
    return '"' + value.replace('"', '""') + '"'


def sql_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def resolve_content_location(location: str) -> str:
    """Resolve S3 URLs to their mounted filesystem path when available."""
    parsed = urlsplit(location)
    if parsed.scheme.lower() != "s3":
        return location
    if not parsed.netloc:
        raise ValueError(f"Invalid S3 contentUrl {location!r}")

    mount_root = Path(os.getenv("S3_MOUNT_PATH", "/s3")).resolve()
    relative_path = Path(parsed.netloc, unquote(parsed.path).lstrip("/"))
    local_path = (mount_root / relative_path).resolve()
    if not local_path.is_relative_to(mount_root):
        raise ValueError(f"S3 contentUrl escapes the mounted storage path: {location!r}")
    return str(local_path)


def postgres_connection_url(location: str) -> str:
    """Keep PostgreSQL credentials in environment variables, not saved views."""
    parsed = urlsplit(location)
    if parsed.scheme not in {"postgres", "postgresql"} or not parsed.username:
        return location
    host = parsed.hostname or ""
    if ":" in host and not host.startswith("["):
        host = f"[{host}]"
    if parsed.port:
        host = f"{host}:{parsed.port}"
    return urlunsplit(parsed._replace(netloc=host))


def schema_property(graph, node, name):
    return graph.value(node, SCHEMA[name]) or graph.value(node, SCHEMA_HTTP[name])


def file_view_name(graph, node) -> str:
    name = schema_property(graph, node, "name")
    if name:
        return str(name)
    if isinstance(node, URIRef):
        uri = urlsplit(str(node))
        identifier = unquote(uri.fragment or PurePosixPath(uri.path).name)
        if identifier:
            return identifier
    location = schema_property(graph, node, "contentUrl")
    if location:
        url = urlsplit(str(location))
        if url.scheme not in {"postgres", "postgresql"}:
            return PurePosixPath(unquote(url.path)).stem
    return ""


def file_sources(dataset_info: dict) -> dict:
    graph = Graph().parse(data=json.dumps(as_croissant(dataset_info)), format="json-ld")
    sources = {}
    seen_names = set()
    for node in graph.subjects(RDF.type, CROISSANT.FileObject, unique=True):
        name = file_view_name(graph, node)
        if not name or name.lower() in seen_names:
            raise ValueError(f"FileObjects must have distinct view names (got {name!r})")
        seen_names.add(name.lower())
        encoding = str(schema_property(graph, node, "encodingFormat") or "")
        encoding = encoding.partition(";")[0].strip().lower()
        location = schema_property(graph, node, "contentUrl")
        if not location:
            raise ValueError(f"FileObject {name!r} is missing contentUrl")

        postgres_schema = None
        postgres_table = None
        if encoding in {"postgresql", "text/sql"}:
            table_location = str(location)
            container = schema_property(graph, node, "containedIn")
            connection_location = (
                schema_property(graph, container, "contentUrl")
                if container is not None
                else None
            )

            if table_location.startswith(("postgresql://", "postgres://")):
                connection_location = table_location
                postgres_schema, postgres_table = "public", name
            elif connection_location and str(connection_location).startswith(
                ("postgresql://", "postgres://")
            ):
                relation_parts = table_location.split(".")
                if len(relation_parts) == 3:
                    _, postgres_schema, postgres_table = relation_parts
                elif len(relation_parts) == 2:
                    postgres_schema, postgres_table = relation_parts
                elif len(relation_parts) == 1:
                    postgres_schema, postgres_table = "public", relation_parts[0]
                else:
                    raise ValueError(
                        f"FileObject {name!r} has an invalid PostgreSQL table reference"
                    )
            else:
                raise ValueError(
                    f"FileObject {name!r} needs a PostgreSQL connection URL in contentUrl or containedIn"
                )

            location = postgres_connection_url(str(connection_location))
        else:
            location = resolve_content_location(str(location))

        sources[name] = (encoding, str(location), postgres_schema, postgres_table)

    if not sources:
        raise ValueError("The dataset has no Croissant FileObjects")
    return sources


def view_query(
    connection,
    name: str,
    encoding: str,
    location: str,
    postgres_schema: str | None = None,
    postgres_table: str | None = None,
) -> str:
    path = sql_literal(location)
    if encoding == "text/csv":
        return f"SELECT * FROM read_csv({path}, header = true, auto_detect = true)"
    if encoding == "application/json":
        source = f"read_json_auto({path})"
        columns = connection.execute(f"DESCRIBE SELECT * FROM {source}").fetchall()
        if len(columns) == 1:
            column_name, column_type = columns[0][:2]
            if column_type.startswith("STRUCT(") and column_type.endswith("[]"):
                field = quote_identifier(column_name)
                return f"SELECT unnest({field}, recursive := true) FROM {source}"
        return f"SELECT * FROM {source}"
    if encoding in {"postgresql", "text/sql"}:
        connection.execute("INSTALL postgres")
        connection.execute("LOAD postgres")
        # A scan can be reopened from a saved view in another DuckDB session.
        return (
            f"SELECT * FROM postgres_scan({path}, "
            f"{sql_literal(postgres_schema or 'public')}, "
            f"{sql_literal(postgres_table or name)})"
        )
    raise ValueError(f"FileObject {name!r} has unsupported encodingFormat {encoding!r}")


def write_views(database_path: Path, dataset_id: str, dataset_info: dict) -> tuple[str, ...]:
    sources = file_sources(dataset_info)
    schema = quote_identifier(dataset_id)
    database_path.parent.mkdir(parents=True, exist_ok=True)
    lock_path = database_path.with_suffix(database_path.suffix + ".lock")
    with FileLock(str(lock_path)):
        # Ontop keeps a read-only connection to the previous database file.
        with TemporaryDirectory(dir=database_path.parent) as temp_dir:
            candidate = Path(temp_dir) / database_path.name
            if database_path.exists():
                shutil.copyfile(database_path, candidate)
            with duckdb.connect(str(candidate)) as connection:
                session_init = os.getenv("DUCKDB_SESSION_INIT_SQL_FILE")
                if session_init:
                    connection.execute(Path(session_init).read_text())
                connection.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")
                for name, (
                    encoding,
                    location,
                    postgres_schema,
                    postgres_table,
                ) in sources.items():
                    query = view_query(
                        connection,
                        name,
                        encoding,
                        location,
                        postgres_schema,
                        postgres_table,
                    )
                    connection.execute(
                        f"CREATE OR REPLACE VIEW {schema}.{quote_identifier(name)} AS {query}"
                    )
            candidate.replace(database_path)
    return tuple(sources)
