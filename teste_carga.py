import asyncio
import grpc
import time
import statistics
import chat_pb2
import sys
import chat_pb2_grpc
from datetime import datetime, timezone

GRPC_TARGET = "localhost:9090"

NUM_CLIENTES = 2
MENSAGENS_POR_CLIENTE = 100
DELAY = 0

latencias = []
recebidas = 0
perdidas = 0


# ----------------------------- RECEPTOR -----------------------------

async def receptor_central():
    """
    Recebe mensagens e calcula:
    latencia = agora - timestamp_enviado
    """
    global latencias, recebidas, perdidas

    username = "receptor_loadtest"

    async with grpc.aio.insecure_channel(GRPC_TARGET) as channel:
        stub_user = chat_pb2_grpc.UserServiceStub(channel)
        stub_session = chat_pb2_grpc.ChatSessionStub(channel)

        # login
        resp = await stub_user.Login(chat_pb2.LoginRequest(username=username))
        token = resp.token
        metadata = (("authorization", f"Bearer {token}"), ("x-user-token", token))

        async def generator():
            # Só precisa responder PONG aos PINGs
            while True:
                yield chat_pb2.ClientEvent(kind=chat_pb2.ClientEvent.PONG)
                await asyncio.sleep(0.2)

        responses = stub_session.Connect(generator(), metadata=metadata)

        async for ev in responses:
            if ev.kind == chat_pb2.ServerEvent.INCOMING:
                recebidas += 1

                if "|ts=" in ev.text:
                    try:
                        ts_envio = int(ev.text.split("|ts=")[1])
                        ts_agora = time.time_ns()
                        lat_ms = (ts_agora - ts_envio) / 1_000_000
                        latencias.append(lat_ms)
                    except:
                        perdidas += 1
                else:
                    perdidas += 1


# ----------------------------- CLIENTES ENVIADORES -----------------------------

async def cliente_sender(n):
    username = f"sender_{n}"

    async with grpc.aio.insecure_channel(GRPC_TARGET) as channel:
        stub_user = chat_pb2_grpc.UserServiceStub(channel)
        stub_msg  = chat_pb2_grpc.MessagingServiceStub(channel)

        resp = await stub_user.Login(chat_pb2.LoginRequest(username=username))
        token = resp.token
        metadata = (("authorization", f"Bearer {token}"), ("x-user-token", token))

        destino = "receptor_loadtest"

        for i in range(MENSAGENS_POR_CLIENTE):
            ts = time.time_ns()
            texto = f"msg{i} de {username}|ts={ts}"

            req = chat_pb2.SendPrivateRequest(
                target_username=destino,
                text=texto
            )

            try:
                await stub_msg.SendPrivate(req, metadata=metadata)
            except:
                pass
            await asyncio.sleep(DELAY)


# ----------------------------- MÉTRICAS -----------------------------

def exibir_metricas(inicio, fim):
    deltaTime = fim - inicio - 1
    print("\n=========== MÉTRICAS VERDADEIRAS (CLIENTE→CLIENTE) ===========")
    print(f"Tempo total: {deltaTime:.2f}s")
    print(f"Recebidas: {recebidas}")
    print(f"Perdidas: {perdidas}")

    if not latencias:
        print("Nenhuma latência registrada.")
        return

    print(f"Média: {statistics.mean(latencias):.2f} ms")
    print(f"Mediana: {statistics.median(latencias):.2f} ms")
    print(f"P95: {statistics.quantiles(latencias, n=100)[94]:.2f} ms")
    print(f"P99: {statistics.quantiles(latencias, n=100)[98]:.2f} ms")

    rps = recebidas / (deltaTime)
    print(f"RPS de entrega: {rps:.2f} msgs/s")


# ----------------------------- MAIN -----------------------------

async def main():
    inicio = time.time()

    task_receptor = asyncio.create_task(receptor_central())
    ts_agora = time.time_ns()
    await asyncio.sleep(1)
    ts_agora2 = time.time_ns()
    
    tasks = [asyncio.create_task(cliente_sender(i)) for i in range(NUM_CLIENTES)]
    await asyncio.gather(*tasks)

    while recebidas < MENSAGENS_POR_CLIENTE*NUM_CLIENTES:
        await asyncio.sleep(.1)

    fim = time.time()
    exibir_metricas(inicio, fim)


if __name__ == "__main__":
    tamanho = len(sys.argv)
    if tamanho > 1 and sys.argv[1]:
        NUM_CLIENTES = int(sys.argv[1])
    if tamanho > 2 and sys.argv[2]:
        MENSAGENS_POR_CLIENTE = int(sys.argv[2])
    if tamanho > 3 and sys.argv[3]:
        DELAY = float(sys.argv[3])    
    print(f"Rodando com {NUM_CLIENTES} Clientes {MENSAGENS_POR_CLIENTE} Mensagens e delay {DELAY}s")
    asyncio.run(main())
