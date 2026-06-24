# grpc_client_terminal.py
import os
import sys
import time
import uuid
import queue
import threading
import requests
from datetime import datetime, timezone

import grpc
import chat_pb2
import chat_pb2_grpc

GRPC_TARGET = os.getenv("GRPC_TARGET", "localhost:9090")

content_type="application/octet-stream"
upload_headers = {'Content-Type': content_type}

stop_event = threading.Event()

def login(stub_user, username):
    req = chat_pb2.LoginRequest(username=username)
    resp = stub_user.Login(req)
    return resp.user_id, resp.username, resp.token

def run_client(username):
    channel = grpc.insecure_channel(GRPC_TARGET)
    stub_user = chat_pb2_grpc.UserServiceStub(channel)
    stub_session = chat_pb2_grpc.ChatSessionStub(channel)
    stub_msg = chat_pb2_grpc.MessagingServiceStub(channel)
    stub_file = chat_pb2_grpc.FileServiceStub(channel)
    stub_group = chat_pb2_grpc.GroupServiceStub(channel)
    stub_admin = chat_pb2_grpc.AdminServiceStub(channel)

    try:
        user_id, username, token = login(stub_user, username)
    except Exception as e:
        print("Login failed:", e)
        return

    print(f"Logged in as {username} (id={user_id}) token={token}")

    out_q = queue.Queue()

    def request_generator():
        while not stop_event.is_set():
            try:
                ev = out_q.get(timeout=1.0)
                yield ev
            except queue.Empty:
                continue

    def reader_thread(responses):
        try:
            for se in responses:
                if se.kind == chat_pb2.ServerEvent.PING:
                    out_q.put(chat_pb2.ClientEvent(kind=chat_pb2.ClientEvent.PONG))
                elif se.kind == chat_pb2.ServerEvent.ACK:
                    print(f"[ACK] op={se.op_id} ok={se.ok} reason={se.reason}")
                elif se.kind == chat_pb2.ServerEvent.INCOMING:
                    print(f"\n[INCOMING] from={se.from_user} conv={se.conversation_id} text={se.text} time={time.time_ns()/1000000}")
                    if se.file_id or se.file_url:
                        print(f"[FILE] id={se.file_id} url={se.file_url}")
                    print("> ", end="", flush=True)
                elif se.kind == chat_pb2.ServerEvent.ERROR:
                    print("[ERROR]", se.reason)
        except Exception as e:
            print("reader ended:", e)
        finally:
            stop_event.set()

    metadata = [("authorization", f"Bearer {token}"),("x-user-token", token)]
    responses = stub_session.Connect(request_generator(), metadata=metadata)
    rt = threading.Thread(target=reader_thread, args=(responses,), daemon=True)
    rt.start()

    try:
        while not stop_event.is_set():
            cmd = input("> ").strip()
            if not cmd:
                continue
            if cmd.startswith("/enviar "):
                parts = cmd.split(" ",2)
                if len(parts) < 3:
                    print("usage: /enviar [USERNAME] [MESSAGE]"); continue
                target = parts[1]; text = parts[2]
                print(f"Tentando Enviar time={time.time_ns()/1000000}")
                try:
                    resp = stub_msg.SendPrivate(
                        chat_pb2.SendPrivateRequest(target_username=target, text=text), metadata=metadata)
                    if resp.ok:
                        print(f"[YOU -> {target}] {text}")
                    else:
                        print("SendPrivate failed:", resp.reason)
                        
                except Exception as e:
                    print("SendPrivate RPC failed:", e)
            elif cmd.startswith("/enviargrupo "):
                parts = cmd.split(" ",2)
                if len(parts) < 3:
                    print("usage: /enviargrupo [GROUP] [MESSAGE]"); continue
                group = parts[1]; text = parts[2]
                try:
                    resp = stub_msg.SendGroup(chat_pb2.SendGroupRequest(group_name=group, text=text), metadata=metadata)
                    if resp.ok:
                        print(f"[YOU -> group:{group}] {text}")
                    else:
                        print("SendGroup failed:", resp.reason)
                except Exception as e:
                    print("SendGroup RPC failed:", e)
            elif cmd.startswith("/enviararquivo "):
                parts = cmd.split(" ",2)
                if len(parts) < 3:
                    print("usage: /enviararquivo [USERNAME] [FILENAME]"); continue
                target = parts[1]; filename = parts[2]
                if not os.path.isfile(filename):
                    print("file not found:", filename); continue
                size = os.path.getsize(filename)
                init_req = chat_pb2.FileUploadInitRequest(filename=os.path.basename(filename), content_type=content_type, expected_size=size)
                try:
                    instr = stub_file.RequestFileUploadPrivate(init_req, metadata=metadata)
                except Exception as e:
                    print("RequestFileUploadPrivate failed:", e); continue
                upload_url = instr.upload_url
                # PUT file
                try:
                    with open(filename, "rb") as fh:
                        r = requests.put(upload_url, data=fh, timeout=120)
                    if r.status_code not in (200,201,204):
                        print("upload failed:", r.status_code, r.text); continue
                except Exception as e:
                    print("upload error:", e); continue
                finish_req = chat_pb2.FileUploadFinishRequest(file_id=instr.file_id, target_username=target)
                try:
                    finish_resp = stub_file.FinishFileUpload(finish_req, metadata=metadata)
                    if finish_resp.ok:
                        print(f"[FILE SENT] file_id={instr.file_id}")
                    else:
                        print("FinishFileUpload failed:", finish_resp.reason)
                except Exception as e:
                    print("FinishFileUpload RPC failed:", e)
            elif cmd.startswith("/enviararquivogrupo "):
                parts = cmd.split(" ",2)
                if len(parts) < 3:
                    print("usage: /enviararquivogrupo [GROUP] [FILENAME]"); continue
                group = parts[1]; filename = parts[2]
                if not os.path.isfile(filename):
                    print("file not found:", filename); continue
                size = os.path.getsize(filename)
                init_req = chat_pb2.FileUploadInitRequest(filename=os.path.basename(filename), content_type="application/octet-stream", expected_size=size)
                try:
                    instr = stub_file.RequestFileUploadGroup(init_req, metadata=metadata)
                except Exception as e:
                    print("RequestFileUploadGroup failed:", e); continue
                upload_url = instr.upload_url
                try:
                    with open(filename, "rb") as fh:
                        r = requests.put(upload_url, data=fh, timeout=120)
                    if r.status_code not in (200,201,204):
                        print("upload failed:", r.status_code, r.text); continue
                except Exception as e:
                    print("upload error:", e); continue
                finish_req = chat_pb2.FileUploadFinishRequest(file_id=instr.file_id, group_name=group)
                try:
                    finish_resp = stub_file.FinishFileUpload(finish_req, metadata=metadata)
                    if finish_resp.ok:
                        print(f"[FILE SENT to group {group}] file_id={instr.file_id}")
                    else:
                        print("FinishFileUpload failed:", finish_resp.reason)
                except Exception as e:
                    print("FinishFileUpload RPC failed:", e)
            elif cmd.startswith("/criargrupo "):
                parts = cmd.split(" ")
                if len(parts) < 3:
                    print("usage: /criargrupo [GROUP] [USERNAME1] [USERNAME2] ...")
                    continue

                group = parts[1]
                members = parts[2:]

                try:
                    resp = stub_group.CreateGroup(
                        chat_pb2.CreateGroupRequest(
                            group_name=group,
                            members=members
                        ),
                        metadata=metadata
                    )
                    if resp.ok:
                        print(f"[GROUP CREATED] {group} id={resp.group_id}")
                    else:
                        print("CreateGroup failed:", resp.reason)
                except Exception as e:
                    print("CreateGroup RPC failed:", e)
            elif cmd.startswith("/outbox "):
                parts = cmd.split(" ", 3)
                if len(parts) < 4:
                    print("usage: /outbox [privado|grupo] [ALVO] [MENSAGEM]")
                    continue

                tipo = parts[1]
                alvo = parts[2]
                texto = parts[3]

                try:
                    if tipo == "privado":
                        resp = stub_msg.SendPrivate(
                            chat_pb2.SendPrivateRequest(
                                target_username=alvo,
                                text=texto,
                                outbox=True
                            ),
                            metadata=metadata
                        )
                    elif tipo == "grupo":
                        resp = stub_msg.SendGroup(
                            chat_pb2.SendGroupRequest(
                                group_name=alvo,
                                text=texto,
                                outbox=True
                            ),
                            metadata=metadata
                        )
                    else:
                        print("tipo deve ser privado ou grupo")
                        continue

                    if resp.ok:
                        print(f"[YOU -> {tipo}:{alvo} OUTBOX] {texto}")
                    else:
                        print("Send failed:", resp.reason)

                except Exception as e:
                    print("Outbox send failed:", e)
            elif cmd == "/sent":
                try:
                    resp = stub_admin.ListSentMessages(chat_pb2.ListSentMessagesRequest(username=username), metadata=metadata)
                    for m in resp.messages:
                        # montar string de status por destinatário
                        print(f"[{m.message_id}] para [{m.Destino}] conv={m.conversation_id} status={m.status} text='{m.text}' file_id={m.file_id}")
                except Exception as e:
                    print("ListSentMessages RPC failed:", e)
            elif cmd == "/received":
                try:
                    resp = stub_admin.ListReceivedMessages(chat_pb2.ListSentMessagesRequest(username=username), metadata=metadata)
                    for m in resp.messages:
                        # montar string de status por destinatário
                        print(f"[{m.message_id}] de [{m.Destino}] conv={m.conversation_id} status={m.status} text='{m.text}' file_id={m.file_id}")
                except Exception as e:
                    print("ListSentMessages RPC failed:", e)
            elif cmd == "/quit":
                stop_event.set()
            else:
                print("Unknown. Commands: /enviar, /enviargrupo, /enviararquivo, /enviararquivogrupo, /criargrupo, /sent, /received, /outbox, /quit")
    except KeyboardInterrupt:
        stop_event.set()

    # cleanup
    try:
        responses.cancel()
    except:
        pass
    rt.join(timeout=1.0)
    channel.close()

if __name__ == "__main__":
    if len(sys.argv) < 2:
        print("Usage: python grpc_client_terminal.py <username>")
        sys.exit(1)
    run_client(sys.argv[1])
