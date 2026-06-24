# worker_message.py
import asyncio
import json
import aiohttp
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from motor.motor_asyncio import AsyncIOMotorClient
import grpc
import chat_pb2, chat_pb2_grpc
from google.protobuf.timestamp_pb2 import Timestamp
from datetime import datetime, timedelta
import threading

from prometheus_client import Counter, Histogram, Gauge, Summary, start_http_server

MSG_RECEIVED = Counter("worker_messages_received_total", "Total mensagens recebidas do Kafka",labelnames=["topic"])
MSG_DELIVERED = Counter("worker_messages_delivered_total", "Mensagens entregues em tempo real",labelnames=["topic", "delivery_type"])
MSG_OFFLINE = Counter("worker_messages_offline_total", "Mensagens ignoradas (destinatário offline)",labelnames=["topic"])

# --------------------------
# CONFIG
# --------------------------
KAFKA_BOOTSTRAP = "kafka1:9092,kafka2:9092"
TOPIC_MESSAGES = "messages"
TOPIC_OUTBOX = "outbox"

MONGO_URI = "mongodb://mongo1:27017,mongo2:27017,mongo3:27017/chatdb?replicaSet=rs0"
DB_NAME = "chatdb"

# Consideramos presença válida se last_seen dentro de TTL
PRESENCE_TTL_SECONDS = 30

class MessageWorker:
    def __init__(self):
        # Mongo async client e DB
        self.mongo_client = AsyncIOMotorClient(MONGO_URI)
        self.mongo = self.mongo_client[DB_NAME]

        # consumer para mensagens
        self.consumer_messages = AIOKafkaConsumer(
            TOPIC_MESSAGES,
            bootstrap_servers=KAFKA_BOOTSTRAP,
            group_id="chat-delivery-workers-v1",        
            auto_offset_reset="earliest",
            enable_auto_commit=False,                   
            max_poll_records=50,                      
            value_deserializer=lambda x: json.loads(x.decode("utf-8")),
        )

        # producer para outbox
        self.producer = AIOKafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP,
            value_serializer=lambda v: json.dumps(v).encode("utf-8")
        )

        # gRPC
        self.grpc_channel = None
        self.stub = None
        
        self.grpc_channels = {} 
        self.channels_lock = asyncio.Lock()

    async def start(self):
        await self.consumer_messages.start()
        await self.producer.start()

        # conecta gRPC async
        #self.grpc_channel = grpc.aio.insecure_channel(GRPC_SERVER_ADDR)
        #self.stub = chat_pb2_grpc.ChatSessionStub(self.grpc_channel)

        print("Message Worker iniciado.")

        try:
            async for kafka_msg in self.consumer_messages:
                await self.process_message(kafka_msg.value)
        finally:
            await self.consumer_messages.stop()
            await self.producer.stop()
            await self.grpc_channel.close()
            self.mongo_client.close()
            
    async def get_grpc_stub(self, grpc_server_address: str):
        """
        Retorna o stub gRPC para um endereço, usando cache de canais.
        """
        async with self.channels_lock:
            # 1. Tenta usar o canal cacheado
            if grpc_server_address in self.grpc_channels:
                channel = self.grpc_channels[grpc_server_address]
                return chat_pb2_grpc.ChatSessionStub(channel)

            # 2. Se não estiver no cache, cria um novo canal
            print(f"[WORKER] Criando novo canal gRPC para: {grpc_server_address}")
            # Não é necessário fechar, gRPC-aio gerencia keep-alive
            channel = grpc.aio.insecure_channel(grpc_server_address)
            self.grpc_channels[grpc_server_address] = channel
            return chat_pb2_grpc.ChatSessionStub(channel)

    async def process_message(self, msg: dict):
        """
        msg esperado conforme API:
        {
          "message_id": "...",
          "conversation_id": "...",
          "from": "username",
          "to": ["alice","bob"],   # ou [] para grupo (assumimos API já expandiu ou worker faz)
          "payload": {"type": "text","text": "hi"} OR {"type":"file","file_id":"..."},
          "metadata": {...},
        }
        """
        print(f"[WORKER] Recebido: {msg}")
        MSG_RECEIVED.labels(topic="chat_messages").inc()
        # Determine recipients: if "to" empty treat as group -> read conversation members
        recipients = msg.get("to", [])
        if not recipients:
            # buscar membros da conversa (assume conversa tem campo members)
            conv_id = msg.get("conversation_id")
            if conv_id:
                conv = await self.mongo.conversations.find_one({"_id": conv_id})
                if conv:
                    members = conv.get("members", [])
                    # remover o remetente
                    sender = msg.get("from")
                    recipients = [m for m in members if m != sender]
                    
         # Persistência única no worker (API não persiste)
        
        msg["to"] = recipients
        await self.store_message(msg)

        # Outbox handling
        if "outbox" in msg.get("channels"):
            await self.publish_outbox(msg)

        # entrega por recipient, mas só se estiver online (verificando Mongo)
        await self.deliver_realtime(msg, recipients)
        
        try:
            await self.consumer_messages.commit()
        except Exception as e:
            print(f"[WORKER] Falha ao commitar offset: {e}")

    async def store_message(self, msg: dict):
        # grava o documento tal qual chegou (você pode querer normalizar campos)
        try:
            # insere com _id = message_id para idempotência (se duplicar, deixe lançar ou ignore)
            doc = dict(msg)
            doc["_id"] = msg.get("message_id")
            doc["created_at"] = datetime.utcnow()
            doc["status"] = "sent"
            # opcional: criar map status por recipient
            await self.mongo.messages.insert_one(doc)
        except Exception as e:
            # se duplicado, apenas logue e continue (idempotência)
            print("[WORKER] store_message error (maybe duplicate):", e)

    async def publish_outbox(self, msg: dict):
        print("[WORKER] Publicando no tópico outbox...")
        await self.producer.send_and_wait(TOPIC_OUTBOX, msg)

    async def is_user_online(self, username: str) -> bool:
        """
        Checa presença no Mongo:
        - procura documento em collection 'presence' com user_id == username e online==True
        - valida last_seen dentro do TTL (PRESENCE_TTL_SECONDS)
        Retorna True/False
        """
        if not username:
            return False
        # supondo schema { "user_id": ..., "online": True, "last_seen": ISODate(...) }
        doc = await self.mongo.presence.find_one({"username": username})
        is_online = doc is not None and doc.get("online")
        grpc_addr = doc.get("grpc_server") if is_online else None
        
        return is_online, grpc_addr
        
    async def enviar_webhook(self, url: str, dados: dict):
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

    async def deliver_realtime(self, msg: dict, recipients: list):
        if not recipients:
            return

        for username in recipients:
            webhook = await self.mongo.webhooks.find_one({"client_id": username})
            try:
                online, grpc_addr = await self.is_user_online(username)
            except Exception as e:
                print(f"[WORKER] Erro checando presença para {username}: {e}")
                online = False
                grpc_addr = None
            if not online:
                MSG_OFFLINE.labels(topic="chat_messages").inc()
                try:
                    await self.mongo.pending_messages.insert_one({
                        "message_id": msg.get("message_id"),
                        "conversation_id": msg.get("conversation_id"),
                        "target_user_id": username,
                        "from_user": msg.get("from", ""),
                        "text": msg.get("payload", {}).get("text", ""),
                        "file_id": msg.get("payload", {}).get("file_id", ""),
                        "file_url": msg.get("payload", {}).get("file_url", ""),
                        "created_at": datetime.utcnow(),
                        "delivered": False
                    })
                    print(f"[WORKER] {username} offline → pendente salva")
                except Exception as e:
                    print("[WORKER] erro salvando pendente:", e)
                
                if webhook:
                    asyncio.create_task(self.enviar_webhook(webhook, msg))
                continue


            try:
                # Se estiver online, grpc_addr não será None
                stub = await self.get_grpc_stub(grpc_addr) 
            except Exception as e:
                print(f"[WORKER] Falha ao criar stub para {grpc_addr}: {e}")
                continue # Pula para o próximo destinatário
                
            # Monta DeliverRequest conforme proto
            payload = msg.get("payload", {})
            text = payload.get("text", "") if payload.get("type") == "text" else ""
            file_id = payload.get("file_id", "") if payload.get("type") == "file" else ""
            file_url = payload.get("file_url", "")
            file_size = str(payload.get("file_size", 0))
            
            req = chat_pb2.DeliverRequest(
                message_id=msg.get("message_id", ""),
                target_user_id=username,
                conversation_id=msg.get("conversation_id", ""),
                from_user=msg.get("from", ""),
                text=text,
                file_id=file_id,
                file_url=file_url,
                file_size=file_size,
                created_at=datetime.utcnow(),
            )
            
            ts = Timestamp()
            ts.GetCurrentTime()
            req.sent_at.CopyFrom(ts)

            try:
                resp = await stub.DeliverMessage(req)
                print(f"[WORKER] Deliver to {username}: ok={getattr(resp, 'ok', False)}")
            except grpc.aio.AioRpcError as e:
                del self.grpc_channels[grpc_addr]
                print(f"[WORKER] Erro gRPC ao entregar para {username}: {e}")
 
            try:
                self.mongo.messages.update_one(
                    {"message_id": msg.get("message_id")},
                    {"$set": {"status": "delivered"}}
                )
            except Exception as e:
                print("[WORKER] erro ao atualizar status delivered:", e)
            
            if webhook:
                print("AQui ",webhook)
                msg["status"] = "delivered"
                asyncio.create_task(self.enviar_webhook(webhook, msg))
                
            MSG_DELIVERED.labels(topic="chat_messages", delivery_type="realtime").inc()

# --------------------------
# MAIN
# --------------------------

def start_prometheus():
    start_http_server(8001)
    print("Prometheus metrics server started on :8001")

async def main():
    threading.Thread(target=start_prometheus, daemon=True).start()
    worker = MessageWorker()
    await worker.start()

if __name__ == "__main__":
    asyncio.run(main())
