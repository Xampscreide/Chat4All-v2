# grpc_server_async.py

import os
import time
import uuid
import json
import asyncio
import aiohttp
from datetime import datetime

import grpc
from grpc import aio
from grpc_health.v1 import health, health_pb2_grpc
from grpc_health.v1 import health_pb2

from motor.motor_asyncio import AsyncIOMotorClient

import chat_pb2
import chat_pb2_grpc

from prometheus_client import start_http_server, Counter, Histogram

import socket

REQUESTS = Counter("grpc_requests_total", "Total gRPC requests", ["method"])
LATENCY = Histogram("grpc_latency_seconds", "gRPC request latency", ["method"])

# -------- CONFIG --------
MONGO_URI = os.getenv("MONGO_URI", "mongodb://mongo1:27017,mongo2:27017,mongo3:27017/chatdb?replicaSet=rs0")
API_BASE = os.getenv("API_BASE", "http://api_nginx:80")
GRPC_SERVER_NAME = socket.gethostname()
GRPC_PORT = int(os.getenv("GRPC_PORT", "50051"))
INTERNAL_SECRET = os.getenv("INTERNAL_SECRET")

PING_INTERVAL = int(os.getenv("PING_INTERVAL", "25"))
PING_TIMEOUT = int(os.getenv("PING_TIMEOUT", "60"))

# -------- infra: ASYNC Mongo --------
mongo = AsyncIOMotorClient(MONGO_URI)
db = mongo.get_default_database()
users_coll = db["users"]
conversations_coll = db["conversations"]
pending_coll = db["pending_messages"]
webhook_coll = db["webhooks"]

# Sessions: username -> Session
sessions = {}
sessions_lock = asyncio.Lock()


class Session:
    def __init__(self, user_id, username):
        self.user_id = user_id
        self.username = username
        self.out_q = asyncio.Queue()
        self.last_pong = time.time()
        self.alive = True

    async def send_proto(self, event):
        await self.out_q.put(event)

    async def send_dict(self, d):
        await self.out_q.put(d)

    async def close(self):
        self.alive = False
        try:
            while not self.out_q.empty():
                await self.out_q.get()
        except:
            pass


# -------- utilities --------
async def publish_presence(user_id, username, online):
    now = datetime.utcnow()
    await db.presence.update_one(
        {"username": username},
        {
            "$set": {
                "username": username,
                "online": online,
                "grpc_server": f"{GRPC_SERVER_NAME}:{GRPC_PORT}",
                "last_seen": now
            }
        },
        upsert=True
    )


async def ensure_user(username):
    u = await users_coll.find_one({"username": username})
    if u:
        return u
    doc = {
        "user_id": str(uuid.uuid4()),
        "username": username,
        "token": str(uuid.uuid4()),
        "created_at": datetime.utcnow()
    }
    print(doc)
    await users_coll.insert_one(doc)
    return doc


async def find_user_by_username(username):
    return await users_coll.find_one({"username": username})


async def find_user_by_token(token):
    return await users_coll.find_one({"token": token})


async def ensure_private_conversation(user_a_id, user_b_id):
    doc = await conversations_coll.find_one({
        "type": "private",
        "members_set": {"$all": [user_a_id, user_b_id], "$size": 2}
    })
    if doc:
        return doc

    conv_id = str(uuid.uuid4())
    doc = {
        "_id": conv_id,
        "type": "private",
        "members": [user_a_id, user_b_id],
        "members_set": [user_a_id, user_b_id],
        "created_at": datetime.utcnow()
    }
    await conversations_coll.insert_one(doc)
    return doc


async def call_api_post(path, payload, timeout=8):
    url = f"{API_BASE}{path}"
    headers = {"X-Internal-Secret": INTERNAL_SECRET}

    try:
        async with aiohttp.ClientSession() as session:
            async with session.post(url, json=payload, headers=headers, timeout=timeout) as r:
                txt = await r.text()
                return r.status, type("Resp", (), {"text": txt, "json": lambda: json.loads(txt)})
    except Exception as e:
        return None, str(e)

async def enviar_webhook(username: str, dados: dict):
        webhook = await webhook_coll.find_one({"client_id": username})
        if not webhook:
            return
        timeout = aiohttp.ClientTimeout(total=3)
        
        async with aiohttp.ClientSession(timeout=timeout) as session:
            try:
                async with session.post(url, json=dados) as resposta:
                    if resposta.status in (200, 204):
                        print("Webhook enviado com sucesso!")
                    else:
                        texto = await resposta.text()
                        print(f"Falha {resposta.status}: {texto}")
            except asyncio.TimeoutError:
                print("Timeout ao enviar webhook")
            except Exception as e:
                print(f"Erro inesperado: {e}")

async def deliver_pending_messages(sess, user_id):
    try:
        cursor = pending_coll.find({"target_user_id": user_id})
        async for msg in cursor:
            await sess.send_dict({
                "message_id": msg.get("message_id", ""),
                "conversation_id": msg.get("conversation_id", ""),
                "from_user": msg.get("from_user", ""),
                "text": msg.get("text", ""),
                "file_id": msg.get("file_id", ""),
                "file_url": msg.get("file_url", ""),
                "file_size": msg.get("file_size", 0),
                "created_at": msg.get("created_at", 0),
            })
            print(f"Entregando mensagem pendende para {user_id}\n")
            try:
                await db.messages.update_one(
                    {"message_id": msg.get("message_id")},
                    {"$set": {"status": "delivered"}}
                )
            except Exception as e:
                print("Erro ao atualizar status delivered:", e)
             
            try:
                await pending_coll.delete_one({
                    "message_id": msg.get("message_id", ""),
                    "target_user_id": user_id
                })
            except Exception as e:
                print("Erro ao exlcluir mensagem dos pending", e)
                
            msg["status"] = "delivered"
            await enviar_webhook(user_id,msg)
            

    except Exception as e:
        print("Erro ao entregar mensagens pendentes:", e)


# -------- gRPC async services --------
class ChatSessionServicer(chat_pb2_grpc.ChatSessionServicer):

    async def Connect(self, request_iterator, context):
        md = dict(context.invocation_metadata())
        auth = md.get("authorization") or md.get("Authorization")
        if not auth:
            await context.abort(grpc.StatusCode.UNAUTHENTICATED, "missing authorization")
        token = auth.split()[-1]

        user = await find_user_by_token(token)
        if not user:
            await context.abort(grpc.StatusCode.UNAUTHENTICATED, "invalid token")

        user_id = user["user_id"]
        username = user["username"]

        sess = Session(user_id, username)
        async with sessions_lock:
            sessions[username] = sess

        await publish_presence(user_id, username, True)

        print(f"[gRPC] {username} connected")

        await deliver_pending_messages(sess, username)

        stop_reader = asyncio.Event()

        async def reader_task():
            try:
                async for ce in request_iterator:
                    if not sess.alive:
                        break
                    if ce.kind in (chat_pb2.ClientEvent.HEARTBEAT, chat_pb2.ClientEvent.PONG):
                        sess.last_pong = time.time()
            except Exception as e:
                print("[gRPC] reader exception:", e)
            finally:
                stop_reader.set()

        asyncio.create_task(reader_task())

        try:
            last_ping = 0

            while sess.alive:
                now = time.time()
                if now - last_ping >= PING_INTERVAL:
                    await sess.send_proto(chat_pb2.ServerEvent(kind=chat_pb2.ServerEvent.PING))
                    last_ping = now

                try:
                    ev = await asyncio.wait_for(sess.out_q.get(), timeout=1.0)

                    if isinstance(ev, chat_pb2.ServerEvent):
                        yield ev
                    else:
                        yield chat_pb2.ServerEvent(
                            kind=chat_pb2.ServerEvent.INCOMING,
                            message_id=ev.get("message_id", ""),
                            conversation_id=ev.get("conversation_id", ""),
                            from_user=ev.get("from_user", ""),
                            text=ev.get("text", ""),
                            file_id=ev.get("file_id", ""),
                            file_url=ev.get("file_url", "")
                        )
                except asyncio.TimeoutError:
                    pass

                if time.time() - sess.last_pong > PING_TIMEOUT:
                    print(f"[gRPC] heartbeat timeout for {username}")
                    break

                if stop_reader.is_set() and sess.out_q.empty():
                    break

        finally:
            await publish_presence(user_id, username, False)
            async with sessions_lock:
                sessions.pop(username, None)
            await sess.close()
            print(f"[gRPC] {username} disconnected")

    async def DeliverMessage(self, request, context):
        target = request.target_user_id
        async with sessions_lock:
            sess = sessions.get(target)

        if sess:
            ev = {
                "message_id": request.message_id,
                "conversation_id": request.conversation_id,
                "from_user": request.from_user,
                "text": request.text,
                "file_id": request.file_id,
                "file_url": request.file_url,
                "file_size": request.file_size,
                "created_at": request.created_at
            }
            await sess.send_dict(ev)
            return chat_pb2.DeliverAck(ok=True)
            
        await pending_coll.insert_one({
            "message_id": message_id,
            "conversation_id": request.conversation_id,
            "target_user_id": target_username,
            "from_user": request.from_user,
            "text": request.text,
            "file_id": request.file_id,
            "file_url": request.file_url,
            "created_at": datetime.utcnow(),
            "delivered": False
        })
        print(f"[gRPC] {target_username} não conectado aqui → salva como pending")
        return chat_pb2.DeliverAck(ok=True)

class UserServiceServicer(chat_pb2_grpc.UserServiceServicer):

    async def Login(self, request, context):
        username = request.username.strip()
        if not username:
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, "username required")

        user = await find_user_by_username(username)
        if not user:
            user = await ensure_user(username)

        return chat_pb2.LoginResponse(
            user_id=user["user_id"],
            username=user["username"],
            token=user["token"]
        )


class MessagingServiceServicer(chat_pb2_grpc.MessagingServiceServicer):

    async def SendPrivate(self, request, context):
        md = dict(context.invocation_metadata())
        auth = md.get("authorization") or md.get("Authorization")
        if not auth:
            return chat_pb2.SendResponse(ok=False, reason="missing token")

        token = auth.split()[-1]
        me = await find_user_by_token(token)
        if not me:
            return chat_pb2.SendResponse(ok=False, reason="invalid token")

        target = await find_user_by_username(request.target_username)
        if not target:
            return chat_pb2.SendResponse(ok=False, reason="target not found")

        conv = await ensure_private_conversation(me["username"], target["username"])

        payload = {
            "message_id": str(uuid.uuid4()),
            "conversation_id": conv["_id"],
            "from": me["username"],
            "to": [target["username"]],
            "channels": ["internal"],
            "payload": {"type": "text", "text": request.text},
            "metadata": {},
        }

        if getattr(request, "outbox", False):
            payload["channels"].append("outbox")

        code, resp = await call_api_post("/v1/messages", payload)
        if not (code and 200 <= code < 300):
            print("PROBLEMA API")
            return chat_pb2.SendResponse(ok=False, reason=str(resp))
        REQUESTS.labels(method="SendMessage").inc()
        return chat_pb2.SendResponse(ok=True, message_id=payload["message_id"])

    async def SendGroup(self, request, context):
        md = dict(context.invocation_metadata())
        auth = md.get("authorization") or md.get("Authorization")
        if not auth:
            return chat_pb2.SendResponse(ok=False, reason="missing token")

        token = auth.split()[-1]
        me = await find_user_by_token(token)
        if not me:
            return chat_pb2.SendResponse(ok=False, reason="invalid token")

        group = await conversations_coll.find_one(
            {"type": "group", "metadata.name": request.group_name}
        )
        if not group:
            return chat_pb2.SendResponse(ok=False, reason="group not found")

        if me["username"] not in group.get("members", []):
            return chat_pb2.SendResponse(ok=False, reason="not a member")

        payload = {
            "message_id": str(uuid.uuid4()),
            "conversation_id": group["_id"],
            "from": me["username"],
            "to": [],
            "channels": ["internal"],
            "payload": {"type": "text", "text": request.text},
            "metadata": {}
        }

        if getattr(request, "outbox", False):
            payload["channels"].append("outbox")

        code, resp = await call_api_post("/v1/messages", payload)
        if not (code and 200 <= code < 300):
            return chat_pb2.SendResponse(ok=False, reason=str(resp))
        REQUESTS.labels(method="SendMessage").inc()
        return chat_pb2.SendResponse(ok=True, message_id=payload["message_id"])


class FileServiceServicer(chat_pb2_grpc.FileServiceServicer):

    async def RequestFileUploadPrivate(self, request, context):
        md = dict(context.invocation_metadata())
        auth = md.get("authorization") or md.get("Authorization")
        if not auth:
            await context.abort(grpc.StatusCode.UNAUTHENTICATED, "missing token")

        token = auth.split()[-1]
        me = await find_user_by_token(token)
        if not me:
            await context.abort(grpc.StatusCode.UNAUTHENTICATED, "invalid token")

        code, resp = await call_api_post("/v1/files/initiate", {
            "filename": request.filename,
            "content_type": request.content_type or "application/octet-stream",
            "expected_size": request.expected_size
        })

        if not (code and 200 <= code < 300):
            await context.abort(grpc.StatusCode.INTERNAL, "file initiate failed")

        j = resp.json()
        return chat_pb2.FileUploadInstructions(
            file_id=j["file_id"],
            upload_url=j["upload_url"],
            method="PUT",
            expires_in=j.get("expires_in", 3600),
        )

    async def RequestFileUploadGroup(self, request, context):
        md = dict(context.invocation_metadata())
        auth = md.get("authorization") or md.get("Authorization")
        if not auth:
            await context.abort(grpc.StatusCode.UNAUTHENTICATED, "missing token")

        token = auth.split()[-1]
        me = await find_user_by_token(token)
        if not me:
            await context.abort(grpc.StatusCode.UNAUTHENTICATED, "invalid token")

        code, resp = await call_api_post("/v1/files/initiate", {
            "filename": request.filename,
            "content_type": request.content_type or "application/octet-stream",
            "expected_size": request.expected_size
        })

        if not (code and 200 <= code < 300):
            await context.abort(grpc.StatusCode.INTERNAL, "file initiate failed")

        j = resp.json()
        return chat_pb2.FileUploadInstructions(
            file_id=j["file_id"],
            upload_url=j["upload_url"],
            method="PUT",
            expires_in=j.get("expires_in", 3600),
        )

    async def FinishFileUpload(self, request, context):

        md = dict(context.invocation_metadata())
        auth = md.get("authorization") or md.get("Authorization")
        if not auth:
            await context.abort(grpc.StatusCode.UNAUTHENTICATED, "missing token")

        token = auth.split()[-1]
        me = await find_user_by_token(token)
        if not me:
            await context.abort(grpc.StatusCode.UNAUTHENTICATED, "invalid token")

        code, resp = await call_api_post("/v1/files/complete", {
            "file_id": request.file_id,
            "checksum": request.checksum
        })

        if not (code and 200 <= code < 300):
            return chat_pb2.FileUploadFinishResponse(ok=False, reason=str(resp))

        j = resp.json() if hasattr(resp, "json") else {}
        file_url = j.get("file_url") or f"{API_BASE}/files/{request.file_id}"

        if request.target_username:
            target = await find_user_by_username(request.target_username)
            if not target:
                return chat_pb2.FileUploadFinishResponse(ok=False, reason="target not found")

            conv = await ensure_private_conversation(me["user_id"], target["user_id"])
            to_list = [target["username"]]

        elif request.group_name:
            group = await conversations_coll.find_one({"type": "group", "metadata.name": request.group_name})
            if not group:
                return chat_pb2.FileUploadFinishResponse(ok=False, reason="group not found")

            if me["username"] not in group.get("members", []):
                return chat_pb2.FileUploadFinishResponse(ok=False, reason="not a member")

            conv = group
            to_list = []
        else:
            return chat_pb2.FileUploadFinishResponse(ok=False, reason="missing target or group")

        msg_payload = {
            "message_id": str(uuid.uuid4()),
            "conversation_id": conv["_id"],
            "from": me["username"],
            "to": to_list,
            "channels": ["internal"],
            "payload": {
                "type": "file",
                "file_id": request.file_id,
                "file_url": file_url,
                "file_size": j.get("file_size")
            },
            "metadata": {
                "filename": getattr(request, "filename", "")
            }
        }

        code2, resp2 = await call_api_post("/v1/messages", msg_payload)
        if not (code2 and 200 <= code2 < 300):
            return chat_pb2.FileUploadFinishResponse(ok=False, reason=str(resp2))

        return chat_pb2.FileUploadFinishResponse(
            file_id=request.file_id,
            file_url=file_url,
            ok=True
        )


class GroupServiceServicer(chat_pb2_grpc.GroupServiceServicer):

    async def CreateGroup(self, request, context):

        md = dict(context.invocation_metadata())
        auth = md.get("authorization") or md.get("Authorization")

        if not auth:
            return chat_pb2.CreateGroupResponse(ok=False, reason="missing token")

        token = auth.split()[-1]
        me = await find_user_by_token(token)

        if not me:
            return chat_pb2.CreateGroupResponse(ok=False, reason="invalid token")

        existing = await conversations_coll.find_one({"type": "group", "metadata.name": request.group_name})
        if existing:
            return chat_pb2.CreateGroupResponse(ok=False, reason="group already exists")

        member_user_ids = []
        for uname in request.members:
            u = await find_user_by_username(uname)
            if not u:
                return chat_pb2.CreateGroupResponse(ok=False, reason=f"user not found: {uname}")
            member_user_ids.append(uname)

        if me["username"] not in member_user_ids:
            member_user_ids.append(me["username"])

        conv_id = str(uuid.uuid4())
        doc = {
            "_id": conv_id,
            "type": "group",
            "members": member_user_ids,
            "metadata": {"name": request.group_name},
            "created_at": datetime.utcnow()
        }

        await conversations_coll.insert_one(doc)
        return chat_pb2.CreateGroupResponse(ok=True, group_id=conv_id)


class AdminServiceServicer(chat_pb2_grpc.AdminServiceServicer):

    async def ListSentMessages(self, request, context):

        md = dict(context.invocation_metadata())
        auth = md.get("authorization") or md.get("Authorization")

        if not auth:
            await context.abort(grpc.StatusCode.PERMISSION_DENIED, "missing token")

        token = auth.split()[-1]
        me = await find_user_by_token(token)

        if not me:
            await context.abort(grpc.StatusCode.PERMISSION_DENIED, "invalid token")

        username = me["username"]

        cursor = db.messages.find({"from": username}).sort("created_at", 1)

        resp_messages = []
        async for doc in cursor:
            payload = doc.get("payload", {})
            text = payload.get("text", "") if payload.get("type") == "text" else ""
            file_id = payload.get("file_id", "") if payload.get("type") == "file" else ""

            sm = chat_pb2.SentMessage(
                message_id=doc.get("message_id") or doc.get("_id"),
                conversation_id=doc.get("conversation_id", ""),
                text=text,
                file_id=file_id,
                created_at=int(doc.get("created_at").timestamp()) if doc.get("created_at") else 0,
                Destino=doc.get("to", []),
                status=doc.get("status")
            )
            resp_messages.append(sm)

        return chat_pb2.ListSentMessagesResponse(messages=resp_messages)

    async def ListReceivedMessages(self, request, context):

        md = dict(context.invocation_metadata())
        auth = md.get("authorization") or md.get("Authorization")

        if not auth:
            await context.abort(grpc.StatusCode.PERMISSION_DENIED, "missing token")

        token = auth.split()[-1]
        me = await find_user_by_token(token)

        if not me:
            await context.abort(grpc.StatusCode.PERMISSION_DENIED, "invalid token")

        username = me["username"]

        cursor = db.messages.find({"to": username}).sort("created_at", 1)

        resp_messages = []
        async for doc in cursor:
            payload = doc.get("payload", {})
            text = payload.get("text", "") if payload.get("type") == "text" else ""
            file_id = payload.get("file_id", "") if payload.get("type") == "file" else ""

            sm = chat_pb2.SentMessage(
                message_id=doc.get("message_id") or doc.get("_id"),
                conversation_id=doc.get("conversation_id", ""),
                text=text,
                file_id=file_id,
                created_at=int(doc.get("created_at").timestamp()) if doc.get("created_at") else 0,
                Destino=[doc.get("from", "")],
                status=doc.get("status")
            )
            resp_messages.append(sm)

        return chat_pb2.ListSentMessagesResponse(messages=resp_messages)


# -------- async serve --------
async def serve():
    server = aio.server()

    health_servicer = health.HealthServicer()
    health_servicer.set('', health_pb2.HealthCheckResponse.SERVING)
    health_pb2_grpc.add_HealthServicer_to_server(health_servicer, server)

    # Registrar os demais servicers
    chat_pb2_grpc.add_ChatSessionServicer_to_server(ChatSessionServicer(), server)
    chat_pb2_grpc.add_UserServiceServicer_to_server(UserServiceServicer(), server)
    chat_pb2_grpc.add_MessagingServiceServicer_to_server(MessagingServiceServicer(), server)
    chat_pb2_grpc.add_FileServiceServicer_to_server(FileServiceServicer(), server)
    chat_pb2_grpc.add_GroupServiceServicer_to_server(GroupServiceServicer(), server)
    chat_pb2_grpc.add_AdminServiceServicer_to_server(AdminServiceServicer(), server)

    server.add_insecure_port(f"[::]:{GRPC_PORT}")

    await server.start()
    print(f"[gRPC] async server listening on 0.0.0.0:{GRPC_PORT} name={GRPC_SERVER_NAME}")

    try:
        await server.wait_for_termination()
    except KeyboardInterrupt:
        await server.stop(None)


if __name__ == "__main__":
    start_http_server(8001)
    asyncio.run(serve())
