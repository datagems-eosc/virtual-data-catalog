import asyncio

import httpx

from vdc_api.resources import ontop_configuration


def test_get_dataset_info_requests_croissant(monkeypatch):
    dataset = {"@id": "dataset-1", "@type": "sc:Dataset"}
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
            return httpx.Response(200, json={"dataset": dataset})

    monkeypatch.setattr(ontop_configuration, "DMM_URL", "https://dmm.example/api")
    monkeypatch.setattr(ontop_configuration.httpx, "AsyncClient", Client)

    result = asyncio.run(ontop_configuration.get_dataset_info("dataset-1", "token"))

    assert result == dataset
    assert request["url"] == "https://dmm.example/api/dataset/get/dataset-1?format=croissant"
    assert request["headers"]["Authorization"] == "Bearer token"
