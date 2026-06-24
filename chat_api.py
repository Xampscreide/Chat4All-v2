# chat_api_single_file.py
import os
import json
import asyncio
from typing import List, Optional, Dict, Any
from datetime import datetime, timedelta
from uuid import uuid4

from fastapi import FastAPI, HTTPException, Header, Depends, Body
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field

# Async DB + Kafka + S3 clients
from motor.motor_asyncio import AsyncIOMotorClient
from aiokafka import AIOKafkaProducer
import boto3
import botocore
import jwt
import socket

from prometheus_fastapi_instrumentator import Instrumentator

# -----------------------------
# Config
# -----------------------------
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka1:9092,kafka2:9092")
MONGO_URI = os.getenv("MONGO_URI", "mongodb://mongo1:27017, mongo2:27017, mongo3:27017/chatdb?replicaSet=rs0")
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio_nginx:80")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadmin")
MINIO_BUCKET = os.getenv("MINIO_BUCKET", "uploads")
JWT_SECRET = os.getenv("JWT_SECRET", "please_change_me")
JWT_ALGO = "HS256"
JWT_EXP_SECONDS = int(os.getenv("JWT_EXP_SECONDS", "3600"))

KAFKA_TOPIC_MESSAGES = os.getenv("KAFKA_TOPIC_MESSAGES", "messages")
KAFKA_TOPIC_WEBHOOK_EVENTS = os.getenv("KAFKA_TOPIC_WEBHOOK_EVENTS", "webhook-events")
KAFKA_TOPIC_PRESENCE = os.getenv("KAFKA_TOPIC_PRESENCE", "presence")
KAFKA_TOPIC_OUTBOX = os.getenv("KAFKA_TOPIC_OUTBOX", "outbox")
INTERNAL_SECRET = os.getenv("INTERNAL_SECRET")

# -----------------------------
# FastAPI app
# -----------------------------
app = FastAPI(title="Chat API - single file implementation")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

# -----------------------------
# DB / clients / kafka producer placeholders
# -----------------------------
mongo_client: Optional[AsyncIOMotorClient] = None
db = None
kafka_producer: Optional[AIOKafkaProducer] = None

# boto3 S3 client (MinIO compatible)
s3_client = None
s3_clientLocal = None
# -----------------------------
# Pydantic models (API contract)
# -----------------------------
class TokenRequest(BaseModel):
    client_id: str
    client_secret: str


class TokenResponse(BaseModel):
    access_token: str
    expires_in: int


class ConversationCreate(BaseModel):
    type: str = Field(..., pattern="^(private|group)$")
    members: List[str]
    metadata: Optional[Dict[str, Any]] = {}


class MessageIn(BaseModel):
    message_id: str
    conversation_id: str
    from_: Optional[str] = Field(None, alias="from")
    to: List[str]
    channels: List[str] = Field(default_factory=lambda: ["all"])
    payload: Dict[str, Any]
    metadata: Dict[str, Any] = Field(default_factory=dict)


class FileInitiateReq(BaseModel):
    filename: str
    content_type: str


class FileInitiateResp(BaseModel):
    file_id: str
    upload_url: str
    expires_in: int = 3600


class FileCompleteReq(BaseModel):
    file_id: str
    checksum: Optional[str] = None


class WebhookReq(BaseModel):
    target_url: str
    events: List[str]


# -----------------------------
# Utility: JWT helpers
# -----------------------------
def create_access_token(subject: str, expires_delta: int = JWT_EXP_SECONDS) -> str:
    now = datetime.utcnow()
    payload = {"sub": subject, "iat": now.timestamp(), "exp": (now + timedelta(seconds=expires_delta)).timestamp()}
    token = jwt.encode(payload, JWT_SECRET, algorithm=JWT_ALGO)
    return token


def decode_token(token: str) -> Dict[str, Any]:
    try:
        data = jwt.decode(token, JWT_SECRET, algorithms=[JWT_ALGO])
        return data
    except jwt.PyJWTError:
        raise HTTPException(status_code=401, detail="Invalid token")


async def get_current_client(authorization: Optional[str] = Header(None)):
    if not authorization:
        raise HTTPException(status_code=401, detail="Missing authorization header")
    parts = authorization.split()
    if len(parts) != 2 or parts[0].lower() != "bearer":
        raise HTTPException(status_code=401, detail="Invalid authorization header")
    token = parts[1]
    payload = decode_token(token)
    client_id = payload.get("sub")
    if not client_id:
        raise HTTPException(status_code=401, detail="Invalid token payload")
    client = await db.users.find_one({"username": client_id})
    if not client:
        # token subject not in DB -> unauthorized
        raise HTTPException(status_code=401, detail="Unknown client")
    return client

async def get_optional_client(authorization: Optional[str] = Header(None),x_internal_secret: Optional[str] = Header(None)):
    """
    Tenta autenticar via JWT. Se X-Internal-Secret for válido, retorna um cliente fictício.
    """
    if x_internal_secret and INTERNAL_SECRET and x_internal_secret == INTERNAL_SECRET:
        # Se o segredo for válido, retorna um objeto client simplificado
        return {"client_id": "grpc-server", "username": "internal-system"}
        
    return await get_current_client(authorization) # Chama a função original de JWT Auth

# -----------------------------
# Startup / Shutdown events
# -----------------------------
@app.on_event("startup")
async def startup():
    global mongo_client, db, kafka_producer, s3_client, s3_clientLocal
    # Mongo
    mongo_client = AsyncIOMotorClient(MONGO_URI)
    db = mongo_client["chatdb"] 

    # Ensure minimal client seeded for testing
    # If clients collection is empty, add a demo client (client_id: test, secret: secret)
    count = await db.users.count_documents({})
    if count == 0:
        await db.users.insert_one({"client_id": "test", "client_secret": "secret", "scopes": ["send_message"]})

    # Kafka producer
    kafka_producer = AIOKafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS)
    await kafka_producer.start()

    # boto3 client for MinIO/S3
    s3_client = boto3.client(
        "s3",
        endpoint_url="http://localhost:9000",
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
        config=botocore.client.Config(signature_version="s3v4",s3={"addressing_style": "path"}),
        region_name="us-east-1",
    )
    
    nginx_host = 'minio_nginx'
    try:
        nginx_ip = socket.gethostbyname(nginx_host)
        print(f"Resolvido {nginx_host} -> {nginx_ip}")
        endpoint_url = f"http://{nginx_ip}:80/"
    except socket.gaierror as e:
        print(f"Erro ao resolver {nginx_host}: {e}")
        endpoint_url = "http://minio_nginx:80/"  # fallback, mas não vai funcionar
    
    s3_clientLocal = boto3.client(
        "s3",
        endpoint_url=endpoint_url,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
        config=botocore.client.Config(signature_version="s3v4",s3={"addressing_style": "path"}),
        region_name="us-east-1",
        use_ssl=False,
    )

    # Ensure S3 bucket exists (non-fatal if exists)
    try:
        s3_client.head_bucket(Bucket=MINIO_BUCKET)
    except Exception:
        try:
            s3_client.create_bucket(Bucket=MINIO_BUCKET)
        except Exception as ex:
            print("Warning: could not create bucket, ensure it exists:", ex)
            
    try:
        s3_clientLocal.head_bucket(Bucket=MINIO_BUCKET)
    except Exception:
        try:
            s3_clientLocal.create_bucket(Bucket=MINIO_BUCKET)
        except Exception as ex:
            # If creation fails, log but continue (MinIO might need special handling in some envs)
            print("Warning: could not create bucket, ensure it exists:", ex)


@app.on_event("shutdown")
async def shutdown():
    global kafka_producer, mongo_client
    if kafka_producer:
        await kafka_producer.stop()
    if mongo_client:
        mongo_client.close()


# -----------------------------
# Routes: Auth
# -----------------------------
@app.post("/auth/token", response_model=TokenResponse)
async def auth_token(req: TokenRequest):
    """
    Simple client credentials. Looks up clients collection in Mongo.
    """
    client = await db.users.find_one({"username": req.username})
    if not client:   #or client.get("client_secret") != req.client_secret
        doc = {"user_id": str(uuid.uuid4()), "username": req.username, "token": str(uuid.uuid4()), "created_at": datetime.utcnow()}
        await db.users.insert_one(doc)
    token = create_access_token(req.username)
    return {"access_token": token, "expires_in": JWT_EXP_SECONDS}


# -----------------------------
# Routes: Conversations
# -----------------------------
@app.post("/v1/conversations")
async def create_conversation(payload: ConversationCreate, client=Depends(get_optional_client)):
    """
    Cria conversas privadas e de grupo com regras corretas.
    """

    ctype = payload.type
    members = payload.members or []
    metadata = payload.metadata or {}

    # valida membros
    if len(members) < 2:
        raise HTTPException(status_code=400, detail="conversation requires at least 2 members")

    # ---------- PRIVATE CHAT ----------
    if ctype == "private":
        if len(members) != 2:
            raise HTTPException(status_code=400, detail="private conversations require exactly 2 members")

        user_a_id = members[1]
        user_b_id = members[2]
        
        # verifica se já existe
        existing = await db.conversations.find_one({"type":"private", "members_set": {"$all": [user_a_id, user_b_id], "$size": 2}})
        if existing:
            return {"conversation_id": str(existing["_id"])}

        doc = {
            "type": "private",
            "members": [user_a_id, user_b_id],
            "members_set": [user_a_id, user_b_id],
            "created_at": datetime.utcnow(),
            "metadata": metadata,
            "_id": str(uuid.uuid4())
        }

        res = await db.conversations.insert_one(doc)
        return {"conversation_id": str(res.inserted_id)}

    # ---------- GROUP CHAT ----------
    elif ctype == "group":

        name = metadata.get("name") or payload.name
        if not name:
            raise HTTPException(status_code=400, detail="group conversation requires 'name'")
              
        # check if name already used
        existing = await db.conversations.find_one({"type": "group", "metadata.name": name})
        if existing:
            raise HTTPException(status_code=400, detail="group already exists")

        # resolve members usernames -> user_ids (ensure users exist)
        member_user_ids = []
        for uname in members:
            u = await db.users.find_one({"username": username})
            if not u:
                # optionally create user or return error; here we return error
                raise HTTPException(status_code=400, detail=f"user not found: {uname}")
            member_user_ids.append(uname)
        
        # include creator if not present
        if client["username"] not in member_user_ids:
            member_user_ids.append(client["username"])

        conv_id = str(uuid.uuid4())
        doc = {
            "_id": conv_id,
            "type": "group",
            "members": member_user_ids,
            "metadata": {"name": name},
            "created_at": datetime.utcnow()
        }
        await db.conversations.insert_one(doc)
        
        return {"conversation_id": conv_id}

    else:
        raise HTTPException(status_code=400, detail="unknown conversation type")


@app.get("/v1/conversations/{conversation_id}/messages")
async def get_conversation_messages(conversation_id: str, since: Optional[int] = None, client=Depends(get_optional_client)):
    query = {"conversation_id": conversation_id}
    if since:
        try:
            ts = datetime.utcfromtimestamp(int(since))
            query["created_at"] = {"$gt": ts}
        except Exception:
            raise HTTPException(status_code=400, detail="Invalid since")
    cursor = db.messages.find(query).sort("created_at", 1)
    out = []
    async for doc in cursor:
        doc["_id"] = str(doc["_id"])
        out.append(doc)
    return out


# -----------------------------
# Routes: Messages
# -----------------------------
@app.post("/v1/messages")
async def post_message(msg: MessageIn, authorization: Optional[str] = Header(None), x_internal_secret: Optional[str] = Header(None)):
    # --------- BYPASS INTERNO ---------
    doc = msg.dict(by_alias=True)
    if x_internal_secret and INTERNAL_SECRET and x_internal_secret == INTERNAL_SECRET:
        client_id = "grpc-server"
    else:
        # --------- Auth normal (JWT) ---------
        if not authorization:
            raise HTTPException(status_code=401, detail="Missing token")
        parts = authorization.split()
        if len(parts) != 2 or parts[0].lower() != "bearer":
            raise HTTPException(status_code=401, detail="Invalid auth header")
        token = parts[1]
        payload = decode_token(token)
        client_id = payload.get("sub")
        if doc["from"] != client_id:
            raise HTTPException(status_code=401, detail="Remetente invalido")
    # Message validation: ensure message_id uniqueness
    doc["from"] = client_id if not doc.get("from") else doc["from"]
    # Publish to Kafka

    try:
        payload_bytes = json.dumps(doc, default=str).encode("utf-8")
        await kafka_producer.send_and_wait(KAFKA_TOPIC_MESSAGES, payload_bytes, key=doc["conversation_id"].encode("utf-8") if doc.get("conversation_id") else None)
    except Exception as e:
        print("Kafka publish failed:", e)
        # we do not fail the API if Kafka temporarily down; still return accepted
    return {"status": "accepted", "message_id": msg.message_id}


# -----------------------------
# Routes: Files (presigned upload resumable pattern)
# -----------------------------
@app.post("/v1/files/initiate", response_model=FileInitiateResp)
async def initiate_file(req: FileInitiateReq, client=Depends(get_optional_client)):
    file_id = str(uuid4())
    # create DB record
    await db.files.insert_one(
        {
            "file_id": file_id,
            "filename": req.filename,
            "content_type": req.content_type,
            "status": "initiated",
            "created_at": datetime.utcnow(),
            "created_by": client["client_id"],
        }
    )
    # Generate presigned PUT URL (client will upload chunks/whole object using this URL)
    try:
        presigned = s3_client.generate_presigned_url(
            "put_object",
            Params={"Bucket": MINIO_BUCKET, "Key": file_id},
            ExpiresIn=3600,
            HttpMethod="PUT",
        )
    except Exception as ex:
        print("Error generating presigned url:", ex)
        raise HTTPException(status_code=500, detail="Could not generate presigned URL")
    return {"file_id": file_id, "upload_url": presigned, "expires_in": 3600}


@app.post("/v1/files/complete")
async def complete_file(req: FileCompleteReq, client=Depends(get_optional_client)):
    # verify object exists
    try:
        head = s3_clientLocal.head_object(Bucket=MINIO_BUCKET, Key=req.file_id)
    except Exception as e:
        print(f"❌ MinIO Error: {e}")
        raise HTTPException(status_code=404, detail="File not found in storage")
    # update DB
    await db.files.update_one(
        {"file_id": req.file_id},
        {"$set": {"status": "completed", "checksum": req.checksum, "size": int(head.get("ContentLength", 0)), "completed_at": datetime.utcnow()}},
    )
    try:
        download_url = s3_client.generate_presigned_url( 
            'get_object',
            Params={
                'Bucket': MINIO_BUCKET,
                'Key': req.file_id,
            },
            ExpiresIn=3600 # Válido por 1 hora
        )
        file_url = download_url 
        
    except Exception as e:
        print(f"❌ MinIO Error generating download URL: {e}")
        file_url = f"{MINIO_EXTERNAL_HOST}/{MINIO_BUCKET}/{req.file_id}"
    return {"file_id": req.file_id, "status": "completed", "file_url": file_url, "file_size": int(head.get("ContentLength", 0))}


# -----------------------------
# Routes: Webhooks registration
# -----------------------------
@app.post("/v1/webhooks")
async def register_webhook(req: WebhookReq, client=Depends(get_optional_client)):
    doc = req.dict()
    doc["client_id"] = client["client_id"]
    doc["created_at"] = datetime.utcnow()
    res = await db.webhooks.insert_one(doc)
    return {"webhook_id": str(res.inserted_id)}


# -----------------------------
# Helpers: create indexes for idempotency + performance (optional)
# -----------------------------
async def _create_indexes():
    try:
        # unique on message_id
        await db.messages.create_index("message_id", unique=True)
        await db.files.create_index("file_id", unique=True)
        await db.conversations.create_index("created_at")
        await db.webhooks.create_index("client_id")
        await db.users.create_index("username", unique=True)
    except Exception as ex:
        print("Index creation warning:", ex)


@app.on_event("startup")
async def _startup_indexes():
    # create recommended indexes after startup
    await _create_indexes()


# -----------------------------
# Simple root
# -----------------------------
@app.get("/")
async def root():
    return {"status": "ok", "version": "1.0"}



def start_metrics(app):
    Instrumentator().instrument(app).expose(app, endpoint="/metrics")
    
start_metrics(app)