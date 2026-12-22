import asyncio

import httpx
import pytest

from vdc_api.resources import ontop_configuration


@pytest.mark.parametrize("wrapped", [True, False])
def test_get_dataset_info_requests_croissant(monkeypatch, wrapped):
    dataset = {
        "nodes": [{"id": "dataset-1", "labels": ["sc:Dataset"], "properties": {}}],
        "edges": [],
    }
    request = {}

    class Client:
        def __init__(self, **kwargs):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            pass

        async def get(self, url, headers):
            request.update(url=url, headers=headers)
            return httpx.Response(200, json={"dataset": dataset} if wrapped else dataset)

    monkeypatch.setattr(ontop_configuration, "DMM_URL", "https://dmm.example/api")
    monkeypatch.setattr(ontop_configuration.httpx, "AsyncClient", Client)

    result = asyncio.run(ontop_configuration.get_dataset_info("dataset-1", "token"))

    assert result == dataset
    assert request["url"] == "https://dmm.example/api/dataset/get/dataset-1?format=croissant"
    assert request["headers"]["Authorization"] == "Bearer token"
