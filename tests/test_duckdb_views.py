import asyncio

import duckdb
import pytest
from rdflib import Graph

from vdc_api.resources import ontop_configuration
from vdc_api.tools.S3 import ontop_inputs
from vdc_api.tools.mapping.mapping_generation import RR


def test_registers_mixed_file_objects_and_keeps_previous_database_on_error(
    tmp_path, monkeypatch
):
    database = tmp_path / "demo.duckdb"
    monkeypatch.setattr(ontop_configuration, "DUCKDB_PATH", database)
    monkeypatch.setattr(ontop_inputs, "S3_DIR", tmp_path)
    csv = tmp_path / "customer's.csv"
    csv.write_text("id,name\n1,Ada\n")
    payments = tmp_path / "payments.json"
    payments.write_text('{"payments": [{"id": 2, "amount": 10}]}')
    dataset_info = {
        "@context": {
            "@vocab": "https://schema.org/",
            "cr": "http://mlcommons.org/croissant/",
            "dg": "http://datagems.eu/TBD/",
            "fileObject": "cr:fileObject",
            "recordSet": "cr:recordSet",
            "field": "cr:field",
            "source": "cr:source",
            "extract": "cr:extract",
            "column": "cr:column",
        },
        "@id": "urn:dataset:metadata-id",
        "@type": "Dataset",
        "dg:status": "ready",
        "distribution": [
            {"@id": "https://example.test/customer-file"},
            {
                "@type": "cr:FileObject",
                "name": 'payment "items"',
                "encodingFormat": "application/json",
                "contentUrl": str(payments),
            },
        ],
        "@included": [
            {
                "@id": "https://example.test/customer-file",
                "@type": "cr:FileObject",
                "name": "customers",
                "encodingFormat": "text/csv; charset=utf-8",
                "contentUrl": {"@value": str(csv)},
            }
        ],
        "recordSet": [
            {
                "@id": "https://example.test/customer-records",
                "@type": "cr:RecordSet",
                "name": "customer_records",
                "field": [
                    {
                        "@type": "cr:Field",
                        "name": "customer name",
                        "source": {
                            "fileObject": {"@id": "https://example.test/customer-file"},
                            "extract": {"column": "name"},
                        },
                    }
                ],
            }
        ],
    }

    async def get_dataset_info(dataset_id, token):
        return dataset_info

    monkeypatch.setattr(ontop_configuration, "get_dataset_info", get_dataset_info)
    with duckdb.connect(str(database)) as connection:
        connection.execute("CREATE TABLE vdc_bootstrap (id VARCHAR)")

    result = asyncio.run(ontop_configuration.add_dataset("dataset-1", "token"))
    assert result["status"] == "ready"
    mapping_file = tmp_path / ontop_inputs.S3_INPUTS_MAPPING_FOLDER / "dataset-1.ttl"
    mappings = Graph().parse(mapping_file, format="turtle")
    mapping_query = str(next(mappings.objects(predicate=RR.sqlQuery)))
    with duckdb.connect(str(database), read_only=True) as reader:
        assert reader.execute(mapping_query).fetchall() == [("Ada",)]
        payment_query = 'SELECT * FROM "dataset-1"."payment ""items"""'
        assert reader.execute(payment_query).fetchall() == [(2, 10)]
        assert reader.execute("SELECT * FROM vdc_bootstrap").fetchall() == []

        dataset_info["distribution"][1]["contentUrl"] = str(tmp_path / "missing.json")
        replacement_csv = tmp_path / "replacement.csv"
        replacement_csv.write_text("id,new_column\n1,Ada\n")
        dataset_info["@included"][0]["contentUrl"] = str(replacement_csv)
        with pytest.raises(duckdb.Error):
            asyncio.run(
                ontop_configuration.generate_duckdb_view("dataset-1", dataset_info)
            )

    with duckdb.connect(str(database), read_only=True) as reader:
        assert reader.execute(mapping_query).fetchall() == [("Ada",)]
        assert reader.execute(payment_query).fetchall() == [(2, 10)]


def test_registers_moma_file_objects_and_maps_fields_by_edge(tmp_path, monkeypatch):
    database = tmp_path / "demo.duckdb"
    monkeypatch.setattr(ontop_configuration, "DUCKDB_PATH", database)
    monkeypatch.setattr(ontop_inputs, "S3_DIR", tmp_path)
    dataset = {
        "nodes": [
            {
                "id": "weather",
                "labels": ["sc:Dataset"],
                "properties": {"status": "ready", "encodingFormat": ["application/json"]},
            }
        ],
        "edges": [],
    }
    for stem, column, value in [("stations", "alt", 54), ("cities", "temp", 20)]:
        path = tmp_path / f"{stem}.csv"
        path.write_text(f"{column}\n{value}\n")
        dataset["nodes"].extend(
            [
                {
                    "id": f"{stem}-file",
                    "labels": ["CSV", "cr:FileObject"],
                    "properties": {
                        "name": f"{stem}.csv",
                        "encodingFormat": "text/csv",
                        "contentUrl": str(path),
                    },
                },
                {"id": stem, "labels": ["cr:RecordSet"], "properties": {"name": stem}},
                {
                    "id": f"{stem}-field",
                    "labels": ["Column", "cr:Field"],
                    "properties": {"name": "reading", "column": column},
                },
            ]
        )
        dataset["edges"].extend(
            {"from": start, "to": end, "labels": [label]}
            for start, end, label in (
                ("weather", f"{stem}-file", "distribution"),
                ("weather", stem, "recordSet"),
                (stem, f"{stem}-field", "field"),
                (f"{stem}-field", f"{stem}-file", "source/fileObject"),
            )
        )

    async def get_dataset_info(dataset_id, token):
        return dataset

    monkeypatch.setattr(ontop_configuration, "get_dataset_info", get_dataset_info)
    assert asyncio.run(
        ontop_configuration.generate_duckdb_view("weather", dataset)
    ) == ("stations.csv", "cities.csv")
    asyncio.run(ontop_configuration.add_dataset("weather", "token"))

    mapping_file = tmp_path / ontop_inputs.S3_INPUTS_MAPPING_FOLDER / "weather.ttl"
    mappings = Graph().parse(mapping_file, format="turtle")
    with duckdb.connect(str(database), read_only=True) as reader:
        rows = {
            reader.execute(str(query)).fetchone()
            for query in mappings.objects(predicate=RR.sqlQuery)
        }
    assert rows == {(54,), (20,)}
