import base64
import hashlib
import hmac
import json
import os
import re
import time
from datetime import datetime, timezone
from typing import Annotated
from uuid import uuid4

from fastapi import Depends, FastAPI, HTTPException, Query, UploadFile
from fastapi.security import OAuth2PasswordBearer, OAuth2PasswordRequestForm

import azurite_crud
from ingestion import containers

app = FastAPI(title="Medallion CSV pipeline")
bearer = OAuth2PasswordBearer(tokenUrl="token", auto_error=False)
LEVEL = {"bronze": 1, "silver": 2, "gold": 3}
USERS = {f"{role}_user": (f"{role}_password", role) for role in LEVEL}
SECRET = os.getenv("JWT_SECRET", "day-2-demo-secret").encode()
MAX_UPLOAD_BYTES = int(os.getenv("MAX_UPLOAD_BYTES", "52428800"))
if not SECRET or MAX_UPLOAD_BYTES < 1:
    raise ValueError("JWT_SECRET must be nonempty and MAX_UPLOAD_BYTES must be positive")


def encoded(data):
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def segment(obj):
    return encoded(json.dumps(obj, separators=(",", ":")).encode())


def decode_segment(part):
    if not re.fullmatch(r"[A-Za-z0-9_-]+", part):
        raise ValueError("Invalid JWT segment")
    return json.loads(base64.urlsafe_b64decode(part + "=" * (-len(part) % 4)))


def signature(message):
    return encoded(hmac.new(SECRET, message.encode("ascii"), hashlib.sha256).digest())


def unauthorized():
    return HTTPException(401, "Invalid credentials or bearer token", headers={"WWW-Authenticate": "Bearer"})


@app.post("/token")
def token(form: Annotated[OAuth2PasswordRequestForm, Depends()]):
    user = USERS.get(form.username)
    if not user or not hmac.compare_digest(form.password.encode(), user[0].encode()):
        raise unauthorized()
    issued = int(time.time())
    claims = {"sub": form.username, "role": user[1], "iat": issued, "exp": issued + 3600}
    message = segment({"alg": "HS256", "typ": "JWT"}) + "." + segment(claims)
    return {"access_token": message + "." + signature(message), "token_type": "bearer",
            "expires_in": 3600, "role": user[1]}


def require_min_role(minimum):
    def check(token: Annotated[str | None, Depends(bearer)]):
        if not token:
            raise unauthorized()
        try:
            header, payload, mac = token.split(".")
            if not hmac.compare_digest(signature(header + "." + payload), mac):
                raise ValueError
            if decode_segment(header)["alg"] != "HS256":
                raise ValueError
            claims = decode_segment(payload)
            role = claims["role"]
            if type(claims["exp"]) is not int or claims["exp"] <= time.time() or USERS[claims["sub"]][1] != role:
                raise ValueError
        except (KeyError, TypeError, ValueError, RecursionError):
            raise unauthorized() from None
        if LEVEL[role] < LEVEL[minimum]:
            raise HTTPException(403, "Insufficient role")
        return claims
    return check


@app.post("/upload", status_code=201, dependencies=[Depends(require_min_role("bronze"))])
def upload(file: UploadFile):
    basename = re.split(r"[/\\]", file.filename or "")[-1]
    if not basename.lower().endswith(".csv"):
        raise HTTPException(400, "Expected a .csv filename")
    content = file.file.read(MAX_UPLOAD_BYTES + 1)
    if len(content) > MAX_UPLOAD_BYTES:
        raise HTTPException(413, "CSV exceeds MAX_UPLOAD_BYTES")
    if not content:
        raise HTTPException(400, "Empty CSV")
    try:
        content.decode("utf-8")
    except UnicodeDecodeError:
        raise HTTPException(400, "CSV must be UTF-8") from None
    stem = re.sub(r"[^A-Za-z0-9_-]+", "_", basename[:-4])[:150] or "upload"
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    name = f"{stamp}_{uuid4().hex}_{stem}.csv"
    url = azurite_crud.upload_file(azurite_crud.BLOB_CONTAINER, name, content)
    return {"blob_name": name, "blob_url": url}


Limit = Annotated[int, Query(ge=1, le=500)]


def read_layer(layer, limit, product_id):
    query = "SELECT TOP @limit * FROM c"
    params = [{"name": "@limit", "value": limit}]
    options = {"enable_cross_partition_query": True}
    if product_id is not None:
        query += " WHERE c.partitionKey = @product"
        params.append({"name": "@product", "value": product_id})
        options = {"partition_key": product_id}
    return list(containers()[layer].query_items(query=query, parameters=params, **options))


@app.get("/bronze", dependencies=[Depends(require_min_role("bronze"))])
def bronze(limit: Limit = 50, product_id: str | None = None):
    return read_layer("bronze", limit, product_id)


@app.get("/silver", dependencies=[Depends(require_min_role("silver"))])
def silver(limit: Limit = 50, product_id: str | None = None):
    return read_layer("silver", limit, product_id)


@app.get("/gold", dependencies=[Depends(require_min_role("gold"))])
def gold(limit: Limit = 50, product_id: str | None = None):
    return read_layer("gold", limit, product_id)
