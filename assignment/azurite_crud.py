import os
from functools import lru_cache

from azure.core.exceptions import ResourceExistsError
from azure.storage.blob import BlobServiceClient, ContentSettings

LOCAL_STORAGE = (
    "DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;"
    "AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==;"
    "BlobEndpoint=http://127.0.0.1:10000/devstoreaccount1;"
)
BLOB_CONTAINER = os.getenv("AZURE_BLOB_CONTAINER", "csv-uploads")


@lru_cache
def get_blob_service():
    return BlobServiceClient.from_connection_string(
        os.getenv("AZURE_STORAGE_CONNECTION_STRING", LOCAL_STORAGE)
    )


def ensure_container(container_name):
    container = get_blob_service().get_container_client(container_name)
    try:
        container.create_container()
    except ResourceExistsError:
        pass
    return container


def upload_file(container_name, blob_name, content: bytes) -> str:
    blob = ensure_container(container_name).get_blob_client(blob_name)
    blob.upload_blob(content, overwrite=True, content_settings=ContentSettings(content_type="text/csv"))
    return blob.url.split("?", 1)[0]


def iter_csv_blobs(container_name):
    container = ensure_container(container_name)
    for blob in container.list_blobs():
        if blob.name.lower().endswith(".csv"):
            yield blob.name, container.download_blob(blob.name).readall()
