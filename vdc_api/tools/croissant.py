MOMA_CONTEXT = {
    "@vocab": "https://schema.org/",
    "sc": "https://schema.org/",
    "cr": "http://mlcommons.org/croissant/",
    "dg": "http://datagems.eu/TBD/",
    "column": "cr:column",
    "dataType": {"@id": "cr:dataType", "@type": "@vocab"},
    "extract": "cr:extract",
    "field": "cr:field",
    "fileObject": "cr:fileObject",
    "key": "cr:key",
    "recordSet": "cr:recordSet",
    "references": "cr:references",
    "sample": "cr:sample",
    "source": "cr:source",
    "status": "dg:status",
}

MOMA_RELATIONSHIPS = {
    "distribution",
    "recordSet",
    "field",
    "containedIn",
    "key",
    "references",
}


def as_croissant(dataset_info: dict) -> dict:
    """Translate a MoMa property graph into the Croissant JSON-LD used by the API."""
    if "nodes" not in dataset_info or "edges" not in dataset_info:
        return dataset_info

    nodes = {}
    datasets = []
    for node in dataset_info["nodes"]:
        properties = dict(node["properties"])
        labels = [label for label in node["labels"] if ":" in label]
        node_type = properties.pop("type", None)
        if node_type and node_type not in labels:
            labels.append(node_type)
        node_id = node["id"]
        nodes[node_id] = {**properties, "@id": node_id, "@type": labels}
        if "sc:Dataset" in labels:
            datasets.append(node_id)

    if len(datasets) != 1:
        raise ValueError("MoMa metadata must contain one sc:Dataset node")

    for edge in dataset_info["edges"]:
        source_id, target_id = edge["from"], edge["to"]
        if source_id not in nodes or target_id not in nodes:
            continue
        node = nodes[source_id]
        reference = {"@id": target_id}
        for label in edge["labels"]:
            if label == "source/fileObject":
                source = {"fileObject": reference}
                if "column" in node:
                    source["extract"] = {"column": node["column"]}
                node.setdefault("source", []).append(source)
            elif label in MOMA_RELATIONSHIPS:
                node.setdefault(label, []).append(reference)

    dataset = nodes.pop(datasets[0])
    return {
        "@context": MOMA_CONTEXT,
        **dataset,
        "@included": list(nodes.values()),
    }
