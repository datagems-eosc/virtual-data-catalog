import json
import os
from pathlib import Path

S3_DIR = Path(os.environ.get("RESULTS_DIR", "/s3/data-model-management"))
S3_INPUTS_FOLDER = Path(os.environ.get("RESULTS_FOLDER", "ontop-inputs"))
S3_INPUTS_MAPPING_FOLDER = S3_INPUTS_FOLDER / "mappings"
S3_INPUTS_ONTOLOGY_FOLDER = S3_INPUTS_FOLDER / "ontologies"


def upload_ontop_properties(file_content: bytes, file_name: str):
    try:
        # Write the dataset file
        dataset_file = S3_DIR / S3_INPUTS_FOLDER / file_name

        # NOTE: If file name exists we overwrite the file silently
        with open(dataset_file, "wb") as f:
            # Save bytes to file
            f.write(file_content)

    except Exception as e:
        raise RuntimeError(f"Failed to upload dataset to results: {str(e)}")


def upload_ontology_file(file_content: bytes, file_name: str):
    try:
        # Write the dataset file
        dataset_file = S3_DIR / S3_INPUTS_ONTOLOGY_FOLDER / Path(file_name)
        dataset_file.parent.mkdir(parents=True, exist_ok=True)

        # NOTE: If file name exists we overwrite the file silently
        with open(dataset_file, "wb") as f:
            # Save bytes to file
            f.write(file_content)

    except Exception as e:
        raise RuntimeError(f"Failed to upload dataset to results: {str(e)}")


def upload_mapping_file(file_content: bytes, file_name: str):
    try:
        # Write the dataset file
        dataset_file = S3_DIR / S3_INPUTS_MAPPING_FOLDER / file_name
        dataset_file.parent.mkdir(parents=True, exist_ok=True)

        # NOTE: If file name exists we overwrite the file silently
        with open(dataset_file, "wb") as f:
            # Save bytes to file
            f.write(file_content)

    except Exception as e:
        raise RuntimeError(f"Failed to upload dataset to results: {str(e)}")


def upload_lenses_file(file_content: bytes, source_id: str):
    """Upsert one dataset's lenses into Ontop's shared lenses.json."""
    dataset_file = S3_DIR / S3_INPUTS_FOLDER / "lenses.json"
    dataset_file.parent.mkdir(parents=True, exist_ok=True)
    try:
        existing = (
            json.loads(dataset_file.read_text())
            if dataset_file.exists()
            else {"relations": []}
        )
        incoming = json.loads(file_content)
        existing["relations"] = [
            relation for relation in existing.get("relations", [])
            if not (
                relation.get("name")
                and len(relation["name"]) > 1
                and relation["name"][1] == f'"{source_id}"'
            )
        ] + incoming.get("relations", [])
        dataset_file.write_text(json.dumps(existing, indent=2) + "\n")
    except Exception as e:
        raise RuntimeError(f"Failed to upload Ontop lenses: {str(e)}")
