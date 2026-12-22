# API Usage

## Table of Contents

- [1. Add a dataset](#1-add-a-dataset)
- [2. Execute a SPARQL query](#2-execute-a-sparql-query)

The development API is available at `https://datagems-dev.scayle.es/vdc/api/v1`.
For a local instance, the API is available at `http://localhost:5002/api/v1`.

The dataset, upload, and SPARQL endpoints require a bearer token. Set
`ACCESS_TOKEN` to a valid token before calling them:

```bash
export ACCESS_TOKEN="<access-token>"
```

## Endpoints

### 1. Add a dataset

`POST /dataset/{dataset_id}` retrieves the dataset profile from the Data Model
Management service and initiates registration for a ready dataset. Replace
`<dataset_id>` with an ID known to that service.

```bash
curl -sS -X POST "https://datagems-dev.scayle.es/vdc/api/v1/dataset/<dataset_id>" \
  -H "Authorization: Bearer ${ACCESS_TOKEN}" \
  -H "Accept: application/json"
```

On success, the response contains `status`, `message`, and `details` fields.

### 2. Execute a SPARQL query

`POST /query/sparql` accepts a JSON object containing a `query` string and
returns the SPARQL results as JSON. This endpoint requires a bearer token.

```bash
curl -sS -X POST "https://datagems-dev.scayle.es/vdc/api/v1/query/sparql" \
  -H "Authorization: Bearer ${ACCESS_TOKEN}" \
  -H "Content-Type: application/json" \
  -H "Accept: application/sparql-results+json" \
  --data '{"query":"SELECT * WHERE { ?s ?p ?o } LIMIT 10"}'
```
