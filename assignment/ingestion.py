"""Run one serialized Blob -> Bronze/Silver/Quarantine -> Gold ingestion pass."""

import csv
import hashlib
import io
import math
import os
from collections import defaultdict
from datetime import date, datetime, timezone
from functools import lru_cache

from azure.cosmos import CosmosClient, PartitionKey
from azure.cosmos.exceptions import CosmosResourceNotFoundError

from azurite_crud import BLOB_CONTAINER, ensure_container, iter_csv_blobs

LOCAL_KEY = (
    "C2y6yDjf5/R+ob0N8A7Cgv30VRDJIWEHLM+4QDU5DE2nQ9nDuVTqobD4b8mGGyPMbIZnqyMsEcaGQy67XIw/Jw=="
)
INTS = {"Base_Sales", "Stock_Availability", "Demand"}
FLOATS = {"Marketing_Effect", "Seasonal_Effect", "Price", "Discount", "Competitor_Price"}
FIELDS = INTS | FLOATS | {"Date", "Product_ID", "Public_Holiday"}
LAYERS = ("bronze", "silver", "quarantine")


def now():
    return datetime.now(timezone.utc).isoformat()


def digest(value):
    return hashlib.sha256(value).hexdigest()


@lru_cache
def containers():
    client = CosmosClient(os.getenv("COSMOS_ENDPOINT", "http://localhost:8081"),
                          credential=os.getenv("COSMOS_KEY", LOCAL_KEY),
                          enable_endpoint_discovery=False)
    db = client.create_database_if_not_exists(os.getenv("COSMOS_DATABASE", "day2_lab"))
    names = {name: name for name in (*LAYERS, "_checkpoints")}
    names["gold"] = os.getenv("COSMOS_CONTAINER", "gold")
    if len(set(names.values())) != len(names):
        raise ValueError("COSMOS_CONTAINER must be distinct from the other layer names")
    return {layer: db.create_container_if_not_exists(id=name, partition_key=PartitionKey("/partitionKey"))
            for layer, name in names.items()}


def typed_row(raw):
    unknown = raw.keys() - FIELDS
    if unknown:
        raise ValueError(f"Unmapped columns: {', '.join(sorted(unknown))}")
    for field in ("Date", "Product_ID", "Demand"):
        if not (raw.get(field) or "").strip():
            raise ValueError(f"Missing required field: {field}")
    result = {}
    for field, value in raw.items():
        value = (value or "").strip()
        try:
            if not value:
                result[field] = None
            elif field in INTS:
                result[field] = int(value)
            elif field in FLOATS:
                result[field] = float(value)
                if not math.isfinite(result[field]):
                    raise ValueError
            elif field == "Public_Holiday":
                result[field] = {"true": True, "false": False, "1": True, "0": False,
                                 "yes": True, "no": False}[value.lower()]
            elif field == "Date":
                result[field] = date.fromisoformat(value).isoformat()
            else:
                result[field] = value
        except (ValueError, KeyError) as exc:
            raise ValueError(f"Invalid {field}: {value!r}") from exc
    return result


def documents(name, blob_id, content):
    # Allow UTF-8 fields larger than the CSV module's default 128 KiB limit.
    csv.field_size_limit(max(csv.field_size_limit(), len(content)))
    reader = csv.reader(io.TextIOWrapper(io.BytesIO(content), encoding="utf-8-sig", newline=""), strict=True)
    headers = next(reader, [])
    timestamp = now()
    for row_number, cells in enumerate(reader, start=1):
        raw = dict(zip(headers, cells))
        ambiguous = len(set(headers)) != len(headers) or len(cells) > len(headers)
        payload = {"headers": headers, "values": cells} if ambiguous else raw
        meta = {"id": f"{blob_id}-{row_number}", "partitionKey": raw.get("Product_ID", "").strip() or "UNKNOWN",
                "source_blob": name, "source_row": row_number, "ingested_at": timestamp}
        bronze = {**meta, "raw": payload}
        yield "bronze", bronze
        try:
            if ambiguous:
                raise ValueError("Duplicate headers or extra unmapped values")
            if set(headers) - FIELDS:
                raise ValueError(f"Unmapped columns: {', '.join(sorted(set(headers) - FIELDS))}")
            cleaned = typed_row(raw)
        except ValueError as exc:
            yield "quarantine", {**bronze, "error": str(exc)}
        else:
            yield "silver", {**meta, **cleaned}


def execute(container, partition, operations):
    try:
        container.execute_item_batch(batch_operations=operations, partition_key=partition)
    except Exception as exc:
        # Cosmos also caps batch payload size. Retry smaller atomic groups on 413.
        if getattr(exc, "status_code", None) != 413 or len(operations) == 1:
            raise
        middle = len(operations) // 2
        execute(container, partition, operations[:middle])
        execute(container, partition, operations[middle:])


def batch_write(layers, records, operation="upsert"):
    groups = defaultdict(list)
    count = 0

    def flush():
        for (layer, partition), ops in groups.items():
            execute(layers[layer], partition, ops)
        groups.clear()

    for layer, doc in records:
        arg = doc if operation == "upsert" else doc["id"]
        groups[layer, doc["partitionKey"]].append((operation, (arg,)))
        count += 1
        if count % 100 == 0:
            flush()
    flush()


def remove_previous(layers, name):
    for layer in LAYERS:
        rows = list(layers[layer].query_items(
            query="SELECT c.id, c.partitionKey FROM c WHERE c.source_blob = @name",
            parameters=[{"name": "@name", "value": name}], enable_cross_partition_query=True))
        batch_write(layers, ((layer, row) for row in rows), "delete")


def rebuild_gold(layers):
    totals = {}
    rows = layers["silver"].query_items(
        query="SELECT c.Product_ID, c.Demand, c.Price, c.Date FROM c",
        enable_cross_partition_query=True)
    timestamp = now()
    for row in rows:
        product, day = row["Product_ID"], row["Date"]
        if product not in totals:
            totals[product] = {"id": digest(product.encode()), "partitionKey": product, "Product_ID": product,
                               "row_count": 0, "total_demand": 0, "price_sum": 0.0, "price_count": 0,
                               "first_date": day, "last_date": day, "updated_at": timestamp}
        agg = totals[product]
        agg["row_count"] += 1
        agg["total_demand"] += row["Demand"]
        if row.get("Price") is not None:
            agg["price_sum"] += row["Price"]
            agg["price_count"] += 1
        agg["first_date"] = min(day, agg["first_date"])
        agg["last_date"] = max(day, agg["last_date"])
    for agg in totals.values():
        count, total = agg.pop("price_count"), agg.pop("price_sum")
        agg["average_price"] = total / count if count else None
    batch_write(layers, (("gold", agg) for agg in totals.values()))
    stale = [doc for doc in layers["gold"].query_items(
        query="SELECT c.id, c.partitionKey FROM c", enable_cross_partition_query=True)
        if doc["partitionKey"] not in totals]
    batch_write(layers, (("gold", doc) for doc in stale), "delete")


def run():
    layers = containers()
    checkpoints = layers["_checkpoints"]
    pending = []
    # A container lease serializes workers while still allowing file uploads.
    with ensure_container(BLOB_CONTAINER).acquire_lease(lease_duration=-1):
        for name, content in iter_csv_blobs(BLOB_CONTAINER):
            blob_id, checksum = digest(name.encode()), digest(content)
            try:
                previous = checkpoints.read_item(blob_id, partition_key=blob_id)
            except CosmosResourceNotFoundError:
                previous = None
            if previous and previous["sha256"] == checksum and previous["status"] == "complete":
                continue
            checkpoint = {"id": blob_id, "partitionKey": blob_id, "source_blob": name,
                          "sha256": checksum, "status": "pending"}
            checkpoints.upsert_item(checkpoint)
            if previous:
                remove_previous(layers, name)
            batch_write(layers, documents(name, blob_id, content))
            pending.append(checkpoint)
        if pending:
            rebuild_gold(layers)
            for checkpoint in pending:
                checkpoint["status"] = "complete"
            batch_write(layers, (("_checkpoints", doc) for doc in pending))
    return len(pending)


if __name__ == "__main__":
    print(f"Processed {run()} changed blob(s).")
