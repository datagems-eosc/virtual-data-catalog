import asyncio
import os
import logging
from pathlib import Path

import duckdb
import httpx
from fastapi import APIRouter, Depends, HTTPException, status, File, UploadFile
from fastapi.responses import PlainTextResponse
from pydantic import BaseModel
import vdc_api.resources.security as security
import json
from vdc_api.tools.S3.ontop_inputs import upload_ontop_properties
from vdc_api.tools.croissant import as_croissant
from vdc_api.tools.ontop.duckdb.views import write_views
from rdflib import Graph
import time

router = APIRouter()
logger = logging.getLogger(__name__)


class MockResponse:
    def __init__(self, status_code: int):
        self.status_code = status_code



DMM_URL = os.getenv("DMM_URL")
DMM_API_TIMEOUT_SECONDS = float(os.getenv("DMM_API_TIMEOUT_SECONDS", "300"))

S3_DIR = Path(os.environ.get("RESULTS_DIR", "/s3/data-model-management"))
S3_INPUTS_FOLDER = Path(os.environ.get("RESULTS_FOLDER", "ontop-inputs"))
S3_INPUTS_MAPPING_FOLDER = Path(
    os.environ.get("RESULTS_FOLDER", "ontop-inputs/mappings")
)
S3_INPUTS_ONTOLOGY_FOLDER = Path(
    os.environ.get("RESULTS_FOLDER", "ontop-inputs/ontologies")
)
S3_INPUTS_VIEWS_FOLDER = Path(
    os.environ.get("RESULTS_FOLDER", "ontop-inputs/views")
)

ONTOP_SPARQL_URL = os.getenv("ONTOP_SPARQL_URL", "http://ontop:8080/sparql")
DUCKDB_PATH = Path(os.getenv("DUCKDB_PATH", "/work/demo.duckdb"))


class SparqlRequest(BaseModel):
    query: str

@router.post("/dataset/{dataset_id}", status_code=status.HTTP_201_CREATED)
async def add_dataset(
    dataset_id: str,
    token: str = Depends(security.oauth2_scheme),
    #    token_payload: dict[str, Any] = Depends(security.require_app_scope)
):
    """
    Create a view into DuckDB for the given dataset_id and add mappings to Ontop.
    Generate the mapping and ontology files for the dataset. Ontop needs to be restarted to apply the changes.
    Returns a success message if the dataset was added successfully.
    """
    dataset_info = await get_dataset_info(dataset_id, token)
    try:
        dataset_info = as_croissant(dataset_info)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc

    croissant_graph = Graph()
    croissant_graph.parse(data=json.dumps(dataset_info), format="json-ld")

    query = """ PREFIX sc: <https://schema.org/>
                PREFIX dg: <http://datagems.eu/TBD/>
                SELECT ?status WHERE {
                    ?dataset a sc:Dataset ;
                    dg:status ?status .
                }
                """
    dataset_status = "unknown"
    for row in croissant_graph.query(query):
        dataset_status = str(row.status)

    # Add mappings to Onto only if the status of the dataset is "ready"
    if dataset_status != "ready":
        logger.warning(
            "Dataset_id=%s has status=%s, skipping DuckDB and Ontop configuration",
            dataset_id,
            dataset_status,
        )
        raise HTTPException(
            status_code=400,
            detail=f"Dataset status is '{dataset_status}'. Please wait until the full profile is ready before adding the dataset to DuckDB and Ontop.",
        )
    try:
        views = await generate_duckdb_view(dataset_id, dataset_info)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    except duckdb.Error as exc:
        logger.warning(
            "DuckDB view generation failed for dataset_id=%s (%s)",
            dataset_id,
            type(exc).__name__,
        )
        raise HTTPException(status_code=422, detail="DuckDB could not create the dataset views") from exc

    await add_mappings_to_ontop(dataset_info, dataset_id, views)
    details = f"Generated Ontop input files for dataset_id={dataset_id}"
    return {
        "status": dataset_status,
        "message": "Dataset integrated into DuckDB and Ontop input files generated. Restart Ontop after loading the generated inputs.",
        "details": details,
    }

async def generate_duckdb_view(dataset_id: str, dataset_info: dict) -> tuple[str, ...]:
    """Create one DuckDB view per Croissant FileObject and return the view names."""
    return await asyncio.to_thread(write_views, DUCKDB_PATH, dataset_id, dataset_info)


async def add_mappings_to_ontop(
    dataset_info: dict, source_name: str, views: tuple[str, ...]
):
    """Generate the dataset's mapping and ontology files in shared results storage."""
    # Import lazily to avoid circular imports during app startup.
    import vdc_api.tools.mapping.mapping_generation as mapping_generation

    mapping_generation.generate_mappings(
        dataset_info, source_id=source_name, views=views
    )

    return MockResponse(status_code=201)  # Mock response for demonstration


def get_db_name_for_dataset_pg(dataset_info: dict) -> str:
    """Retrieve the database name from the dataset_info by looking for a node of type "dg:DatabaseConnection" and extracting its name property."""
    name = ""
    for node in dataset_info.get("nodes", []):
        if node.get("properties", {}).get("type") != "dg:DatabaseConnection":
            continue

        name = node.get("properties", {}).get("name")
        if isinstance(name, str) and name:
            return name
        if isinstance(name, dict):
            value = name.get("@value") or name.get("value")
            if isinstance(value, str) and value:
                return value

    return name




async def get_dataset_info(dataset_id: str, token) -> dict:
    """
    Get the dataset information from the DMM API for the given dataset_id. The token is used for authentication with the DMM API.
    Returns the dataset information as a dictionary if the request is successful, or raises an HTTPException.
    """
    request_url = f"{DMM_URL}/dataset/get/{dataset_id}?format=croissant"

    try:
        timeout = httpx.Timeout(DMM_API_TIMEOUT_SECONDS)
        async with httpx.AsyncClient(timeout=timeout) as client:
            response = await client.get(
                request_url,
                headers={
                    "accept": "application/json",
                    "Authorization": f"Bearer {token}",
                },
            )

            if response.status_code == 200:
                payload = response.json()
                if isinstance(payload, dict) and "dataset" in payload:
                    dataset_info = payload["dataset"]
                else:
                    dataset_info = payload

            else:
                logger.warning(
                    "DMM request failed for dataset_id=%s with status_code=%s and body=%s",
                    dataset_id,
                    response.status_code,
                    response.text[:500],
                )
                raise HTTPException(
                    status_code=response.status_code,
                    detail=response.text or "Dataset not found in DMM",
                )
    except httpx.ReadTimeout as exc:
        logger.exception(
            "Timed out waiting for DMM response for dataset_id=%s after %ss",
            dataset_id,
            DMM_API_TIMEOUT_SECONDS,
        )
        raise HTTPException(
            status_code=504,
            detail=f"Timed out waiting for DMM API after {DMM_API_TIMEOUT_SECONDS} seconds",
        ) from exc
    except httpx.RequestError as e:
        logger.exception("RequestError while calling DMM for dataset_id=%s", dataset_id)
        raise HTTPException(
            status_code=500, detail=f"Error connecting to DMM API: {str(e)}"
        )

    if not isinstance(dataset_info, dict):
        logger.error(
            "Unexpected DMM payload type for dataset_id=%s: %s",
            dataset_id,
            type(dataset_info).__name__,
        )
        raise HTTPException(
            status_code=502,
            detail="Unexpected response format from DMM API",
        )

    return dataset_info


def get_db_name_for_dataset(dataset_info: dict) -> str:
    """Retrieve the database name from the dataset_info"""
    graph = Graph()
    graph.parse(data=json.dumps(dataset_info), format="json-ld")

    query = """ PREFIX dg: <http://datagems.eu/TBD/>
                PREFIX sc: <https://schema.org/>
                SELECT ?name WHERE {
                    ?db a dg:DatabaseConnection ;
                    sc:name ?name .
                }
                """

    results = graph.query(query)
    for row in results:
        return str(row.name)

    return ""


@router.get("/ontop/ontology", response_class=PlainTextResponse)
async def get_ontop_ontology():
    """Return the Ontop ontology file as raw text."""
    try:
        folder = S3_DIR / S3_INPUTS_FOLDER / "ontologies"
        if folder.exists() and any(
            f.is_file() and f.suffix == ".ttl" for f in folder.iterdir()
        ):
            ontology = Graph()
            for file in folder.iterdir():
                if file.is_file() and file.suffix == ".ttl":
                    with open(file, "r") as f:
                        ontology.parse(data=f.read(), format="turtle")
            return ontology.serialize(format="turtle")
        else:
            file = S3_DIR / S3_INPUTS_FOLDER / "ontology.ttl"
            with open(file, "r") as f:
                return f.read()
    except Exception as e:
        raise RuntimeError(f"Failed to read ontop ontology: {str(e)}")


@router.get("/ontop/mapping", response_class=PlainTextResponse)
async def get_ontop_mapping():
    """Return the Ontop mapping file as raw text."""
    try:
        folder = S3_DIR / S3_INPUTS_FOLDER / "mappings"
        if folder.exists() and any(
            f.is_file() and f.suffix == ".ttl" for f in folder.iterdir()
        ):
            mappings = Graph()
            for file in folder.iterdir():
                if file.is_file() and file.suffix == ".ttl":
                    with open(file, "r") as f:
                        mappings.parse(data=f.read(), format="turtle")
            return mappings.serialize(format="turtle")
        else:
            file = S3_DIR / S3_INPUTS_FOLDER / "mapping.ttl"
            with open(file, "r") as f:
                return f.read()
    except Exception as e:
        raise RuntimeError(f"Failed to read ontop mapping: {str(e)}")


@router.get("/ontop/properties", response_class=PlainTextResponse)
async def get_ontop_properties():
    """Return the Ontop properties file as raw text."""
    try:
        file = S3_DIR / S3_INPUTS_FOLDER / "ontop.properties"
        with open(file, "r") as f:
            return f.read()
    except Exception as e:
        raise RuntimeError(f"Failed to read ontop properties: {str(e)}")


@router.get("/ontop/lenses", response_class=PlainTextResponse)
async def get_ontop_lenses():
    """Return the Ontop lenses file as raw text."""
    try:
        file = S3_DIR / S3_INPUTS_FOLDER / "lenses.json"
        with open(file, "r") as f:
            return f.read()
    except Exception as e:
        raise RuntimeError(f"Failed to read ontop lenses: {str(e)}")


@router.post("/s3/upload")
async def upload_file(
    token: str = Depends(security.oauth2_scheme), file: UploadFile = File(...)
):
    """Endpoint to upload files to S3."""
    try:
        content = await file.read()
        upload_ontop_properties(content, file.filename)
    except Exception as e:
        logger.exception("Failed to read file")
        raise HTTPException(status_code=500, detail=f"Error reading file: {str(e)}")


@router.post("/query/sparql")
async def execute_sparql_query(
    body: SparqlRequest, token: str = Depends(security.oauth2_scheme)
):
    """Endpoint to execute SPARQL queries against the Ontop endpoint."""

    query = body.query
    logger.info("Received SPARQL query: %s", query)

    headers = {
        "Content-Type": "application/sparql-query",
        "Accept": "application/sparql-results+json",
    }

    timeout = httpx.Timeout(connect=60.0, read=600.0, write=600.0, pool=600.0)
    async with httpx.AsyncClient(timeout=timeout) as client:
        start_time = time.perf_counter()
        resp = await client.post(ONTOP_SPARQL_URL, content=query, headers=headers)
        elapsed = time.perf_counter() - start_time

    logger.info("SPARQL query executed in %.3fs (status=%s)", elapsed, resp.status_code)

    if resp.status_code != 200:
        raise HTTPException(
            status_code=500, detail=f"Ontop SPARQL query failed: {resp.text}"
        )

    return resp.json()
