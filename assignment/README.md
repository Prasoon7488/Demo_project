# Medallion CSV ingestion

Upload a UTF-8 CSV to FastAPI, run the ingestion worker, then query product demand through the role-protected API. Uploads return HTTP 201 as soon as Blob Storage accepts the file. The worker runs independently and exits after one pass.

```mermaid
flowchart LR
    U[Client] -->|Credentials| T[POST /token]
    T -->|Bearer JWT| U
    U -->|Multipart CSV| A[POST /upload]
    A --> B[(Blob Storage)]
    B -->|CSV bytes| W[ingestion.py]
    W <-->|SHA-256 per blob name| C[(_checkpoints)]
    W --> R[(Bronze raw rows)]
    W --> V{Validate and cast}
    V -->|Valid| S[(Silver)]
    V -->|Invalid| Q[(Quarantine)]
    S -->|Stream projected rows| G[(Gold product summaries)]
    R --> API[Role-protected GET endpoints]
    S --> API
    G --> API
```

## Local setup

Use Python 3.10+ and Docker with Linux containers. In PowerShell, run these commands from the project directory. If the emulators already listen on ports 10000 and 8081, use the existing instances.

```powershell
docker run -d --name medallion-azurite -p 127.0.0.1:10000:10000 -v medallion-blobs:/data mcr.microsoft.com/azure-storage/azurite azurite-blob --blobHost 0.0.0.0 --location /data --skipApiVersionCheck
docker run -d --name medallion-cosmos -p 127.0.0.1:8081:8081 -p 127.0.0.1:1234:1234 -v medallion-cosmos-data:/data mcr.microsoft.com/cosmosdb/linux/azure-cosmos-emulator:vnext-latest
python -m venv .venv
.\.venv\Scripts\python -m pip install -r requirements.txt
```

The defaults target Azurite on port 10000 and the Cosmos DB for NoSQL vNext HTTP gateway on port 8081. For the classic HTTPS emulator, set `COSMOS_ENDPOINT=https://localhost:8081` and configure Python to trust its exported certificate. [Azurite configuration](https://learn.microsoft.com/en-us/azure/storage/common/storage-use-azurite) · [Cosmos vNext emulator](https://learn.microsoft.com/en-us/azure/cosmos-db/emulator-linux) · [Emulator certificate setup](https://learn.microsoft.com/en-us/azure/cosmos-db/how-to-develop-emulator)

All eight environment settings and their defaults appear in [.env.example](.env.example). To override one, set it in each process environment, for example `$env:COSMOS_DATABASE = "my_lab"`. To share a local configuration, copy `.env.example` to `.env`, edit it, and run this loader in each PowerShell session before starting Python. It preserves the equals signs inside account keys and connection strings.

```powershell
Get-Content .env | Where-Object { $_ -match '^[A-Z_]+=' } | ForEach-Object {
    $name, $value = $_ -split '=', 2
    [Environment]::SetEnvironmentVariable($name, $value, 'Process')
}
```

Start the API and open [Swagger UI](http://127.0.0.1:8000/docs). **Authorize** accepts the demo credentials below. The service creates its Cosmos containers on the first data query or ingestion run.

```powershell
.\.venv\Scripts\python -m uvicorn main:app --host 127.0.0.1 --port 8000
```

## Roles

| Username | Password | Level | POST /upload | GET /bronze | GET /silver | GET /gold |
|---|---|---:|---|---|---|---|
| bronze_user | bronze_password | 1 | Yes | Yes | No | No |
| silver_user | silver_password | 2 | Yes | Yes | Yes | No |
| gold_user | gold_password | 3 | Yes | Yes | Yes | Yes |

`POST /token` accepts URL-encoded username and password fields and issues a one-hour HS256 bearer token. Protected routes return 401 for missing, invalid or expired credentials and 403 for insufficient role. The credentials and default signing secret are public local-demo values.

## Upload, ingest and query

From a second PowerShell session in the project directory, create a sample with two valid rows and one invalid demand. The API takes a multipart field named `file`.

```powershell
@'
Date,Product_ID,Demand,Price,Public_Holiday
2026-01-05,P1,7,12.50,false
2026-01-06,P1,9,13.50,true
2026-01-06,P2,unknown,8.00,false
'@ | Set-Content -Encoding utf8 demand.csv

$api = 'http://127.0.0.1:8000'
$token = Invoke-RestMethod -Method Post "$api/token" -Body @{username='gold_user'; password='gold_password'}
$auth = @{Authorization="Bearer $($token.access_token)"}
curl.exe --fail-with-body -H "Authorization: $($token.access_token)" -F "file=@demand.csv" "$api/upload"
.\.venv\Scripts\python ingestion.py
Invoke-RestMethod "$api/gold?product_id=P1&limit=10" -Headers $auth
.\.venv\Scripts\python ingestion.py
```

In a fresh database, P1 has `row_count=2`, `total_demand=16`, and `average_price=13`. The three source records appear in Bronze, and the invalid P2 row appears in Quarantine with its error. The second worker pass reports zero changed blobs. Each upload receives a new timestamped UUID name and counts as a distinct source.

Each layer endpoint returns a JSON array. Supply `product_id` to route the query to that partition. Omit it to query across partitions. The default limit is 50 and the accepted range is 1–500.

## Row and recovery semantics

- The CSV header names are case-sensitive. Every data record needs a nonblank `Date`, `Product_ID`, and integer `Demand`. Optional integers are `Base_Sales` and `Stock_Availability`. Optional floats are `Marketing_Effect`, `Seasonal_Effect`, `Price`, `Discount`, and `Competitor_Price`. `Public_Holiday` accepts true/false, yes/no, or 1/0, ignoring case. Use ISO dates such as `2026-01-05`.
- Bronze retains original CSV cell strings and a 1-based data record number. Rows with duplicate headers or surplus values preserve ordered header and value arrays. Unknown columns, ambiguous mappings and invalid field values go to Quarantine. Blank product identifiers use the `UNKNOWN` partition. Silver trims surrounding whitespace and stores blank optional values as null.
- Gold streams four fields from Silver and keeps one accumulator per product. Missing prices are excluded from the mean. A product with no prices has a null average.
- Checkpoints are keyed by blob name and contain the SHA-256 digest of its bytes. Replacing a blob under the same name replaces its derived rows. A checkpoint becomes complete only after Gold succeeds. Rerun the worker after a failure. A file-level parsing error (such as an unterminated quoted field) requires correcting the source. Each row document must fit Cosmos DB's item-size limit.
- A lease on the upload container serializes worker passes. Normal exit and handled exceptions release it. If the worker is forcibly terminated, confirm the worker has stopped, break the container lease using Azure Storage Explorer or the Blob SDK, and rerun ingestion. Cosmos batches are atomic within a partition. Readers can observe partial updates during a pass.
