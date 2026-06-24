# 💬 Chat4All v2 — Plataforma de Mensageria Distribuída

**Chat4All v2** é uma plataforma de comunicação **ubíqua**, projetada para **alta escalabilidade horizontal**, **tolerância a falhas** e **elevado throughput**. A arquitetura distribui a carga de processamento e persistência para garantir a entrega de mensagens em tempo real e offline.

---

## 📌 Sumário

* [Arquitetura](#-arquitetura)
* [Componentes](#-componentes)
* [Fluxo de Mensagens](#-fluxo-de-mensagens)
* [Instalação e Execução](#-instalação-e-execução)
* [Documentação da API](#-documentação-da-api)
* [Persistência](#-persistência)
* [Entrega em Tempo Real (gRPC)](#-entrega-em-tempo-real-grpc)
* [Workers & Store-and-Forward](#-workers--store-and-forward)
* [Storage de Arquivos](#-storage-de-arquivos)
* [Auto-Heal Monitor](#-auto-heal-monitor)
* [Testes de Carga](#-testes-de-carga)
* [Métricas](#-métricas)
* [Falhas e Recuperação](#-falhas-e-recuperação)
* [Roadmap Futuro](#-roadmap-futuro)
* [Licença](#-licença)

---

## 🏗️ Arquitetura

A arquitetura utiliza **serviços *stateless*** (API, gRPC) e componentes distribuídos (**Kafka, MongoDB, MinIO**) para gerenciar o estado da aplicação e o roteamento.

| Componente | Função Principal | Características |
| :--- | :--- | :--- |
| **API (REST)** | Frontend principal para clientes. | **Stateless**, 3+ réplicas, autenticação **JWT**. |
| **Kafka** | **Backbone assíncrono**, garantia de entrega. | 2 brokers + Zookeeper. |
| **Workers** | Persistência, roteamento e `store-and-forward`. | 3+ instâncias, centraliza lógica de entrega. |
| **gRPC Servers** | Entrega de mensagens em tempo real. | **Stateless**, sessões *sticky* via Envoy + hash do usuário. |
| **MongoDB RS** | Persistência de mensagens, estado e presença. | **Replicaset** para alta disponibilidade. |
| **MinIO** | Storage distribuído de arquivos grandes. | 4 nós replicados, balanceamento por **Nginx**. |---

## 📦 Componentes

### API REST
* Autenticação **JWT**.
* Criação de conversas e envio de mensagens.
* Geração de **presigned URLs** para upload de arquivos.
* Registro de **webhooks**.

### gRPC
* Mantém **sessão persistente** por usuário.
* Realiza entregas em **tempo real**.
* Atualiza estados de confirmação (`SENT`/`DELIVERED`).
* Atualiza `presence` no MongoDB.

### Kafka
* **`topic messages`**: Entrada principal de todas as mensagens.
* **`topic outbox`**: Notificações externas (futuro/webhooks).

### Workers
* Persistem mensagens (`messages`).
* Armazenam mensagens offline (`pending_messages`).
* Entregam mensagens via gRPC.
* Disparam webhooks.

---

## 🚦 Fluxo de Mensagens

### Online (Tempo Real)
A mensagem é processada imediatamente pelo *worker* e enviada ao servidor gRPC correto para a entrega instantânea.

> `Client/gRPC → API → Kafka → Worker → gRPC(serverX) → Client B`

### Offline (Store-and-Forward)
O *worker* armazena a mensagem. A entrega ocorre quando o cliente se reconecta.

> `Client/gRPC → API → Kafka → Worker → pending_messages → (aguarda) → gRPC → Client B`

### Envio de Arquivo
O upload é feito diretamente para o MinIO após a API gerar uma URL temporária.

> `Client/gRPC → API /files/initiate → presigned URL → PUT file → /files/complete → Kafka → Worker → entrega`---

## 🚀 Instalação e Execução

### Pré-requisitos
* **Docker**
* **Docker Compose v2**

### Rodando tudo
```bash
docker-compose up -d --build --scale chat_api=1 --scale grpc_server=1 --scale chat_worker=1 --scale outbox_worker=1
```

### Serviços e Portas Principais
| Serviço | Porta(s) | Descrição |
| :--- | :--- | :--- |
| Envoy | 9090 | Gerencia réplicas gRPC com sticky session |
| Nginx MinIO LB | 9000 | Load balancer para Upload/Download de arquivos |
| Nginx API LB | 9000/9001 | Load balancer para API |
| Kafka | "19092, 19093" | 2 Brokers |
| MongoDB | 27017 | Banco distribuido |


## 📚 Documentação da API

### Autenticação
| Método | Endpoint | Descrição |
| :--- | :--- | :--- |
| `POST` | `/auth/token` | Geração de JWT para acesso. |

### Conversas e Mensagens
| Método | Endpoint | Descrição |
| :--- | :--- | :--- |
| `POST` | `/v1/conversations` | Cria uma nova conversa. |
| `GET` | `/v1/conversations/{id}/messages` | Recupera histórico de mensagens. |
| `POST` | `/v1/messages` | Envia uma nova mensagem. |
### Arquivos
| Método | Endpoint | Descrição |
| :--- | :--- | :--- |
| `POST` | `/v1/files/initiate` | Inicia upload, retorna *presigned URL*. |
| `POST` | `/v1/files/complete` | Finaliza o upload e notifica o sistema. |

### Webhooks
| Método | Endpoint | Descrição |
| :--- | :--- | :--- |
| `POST` | `/v1/webhooks` | Registra um *callback* externo. |
---

## 📄 Parte 4: Persistência, gRPC e Workers

---

## 💾 Persistência

O **MongoDB Replicaset** armazena as seguintes *collections*:

* **`messages`**: Armazena o texto, metadados e o **estado final** da mensagem.
* **`pending_messages`**: Mensagens não entregues (`store-and-forward`), excluídas após a entrega.
* **`presence`**: Mapeia `user_id` para o `grpc_server_base` (usado para **sticky routing**).
* **`webhook`**: Configurações de *callbacks* externos por usuário.
* **`conversations`**: Metadados da conversas.

---

## ⚡ Entrega em Tempo Real (gRPC)

* A **sessão** do usuário é registrada na *collection* `presence` ao conectar.
* O Worker consulta `presence` para chamar o servidor gRPC correto.
* A sessão é removida do Mongo quando o cliente desconecta.
* **Estados suportados**: `SENT` e `DELIVERED`. (`READ` planejado para futuro).

---

## 💼 Workers & Store-and-Forward

* Se o destinatário estiver offline, o Worker grava a mensagem em **`pending_messages`**.
* Na reconexão, o Worker é acionado através de uma chamada `deliver_pending_messages(user_id)` pelo servidor gRPC.
* As mensagens pendentes são entregues, e o *status* é atualizado.

---

## 🖼️ Storage de Arquivos

* **MinIO distribuído** (4 nós replicados).
* Upload via **presigned URL** para segurança e eficiência.
* Suporta PDFs, imagens e arquivos grandes de até **2GB**.
* Balanceado por Nginx.

---

## 🩺 Auto-Heal Monitor

* Serviço interno para verificar *containers* mortos ou inoperantes.
* **Recria serviços automaticamente** para garantir a continuidade.
* Testado com sucesso ao derrubar Workers, API e gRPC servers.
> **Nota:** Este serviço simula alta disponibilidade fora de um ambiente orquestrado como Kubernetes.

---

## 🚨 Falhas e Recuperação

Falhas simuladas demonstraram a robustez do design distribuído e do Auto-Heal.

| Componente Simulado | Resultado |
| :--- | :--- |
| **Workers** | Auto-heal recria sem perda de dados. |
| **gRPC servers** | Clientes reconectam automaticamente, sessões restabelecidas. |
| **API nodes** | Nginx redireciona o tráfego para réplicas saudáveis. |
| **Mongo secundário** | Sem impacto no serviço (graças ao replicaset). |
| **Kafka / MinIO (nó secundário)** | Funcionamento normal e cluster estável devido à replicação. |

---

## 📈 Testes de Carga

Os testes foram realizados simulando **1 cliente principal** e **10–30 clientes** enviando mensagens simultaneamente. Cada mensagem exige a confirmação `DELIVERED` para validar o TPS.

| Métrica | Valor |
| :--- | :--- |
| **Throughput máximo** | ~1.200 msgs/s |
| **Latência média** | 40–250ms |
| **Perda de mensagens** | 0 (Garantia via Kafka) |

---

## 📊 Métricas

Atualmente, métricas de alto nível (`msgs/s`, latência média, tempo total de ciclo) são coletadas via script.
> **Roadmap** inclui integração completa com **Prometheus + Grafana** para histograms, counters e gauges.

---

## 🚨 Falhas e Recuperação

Falhas simuladas demonstraram a robustez do design distribuído e do Auto-Heal.

| Componente Simulado | Resultado |
| :--- | :--- |
| **Workers** | Auto-heal recria sem perda de dados. |
| **gRPC servers** | Clientes reconectam automaticamente, sessões restabelecidas. |
| **API nodes** | Nginx redireciona o tráfego para réplicas saudáveis. |
| **Mongo secundário** | Sem impacto no serviço (graças ao replicaset). |
| **Kafka / MinIO (nó secundário)** | Funcionamento normal e cluster estável devido à replicação. |
---

## 🛣️ Roadmap Futuro

* Upload **resumable** (multipart) de arquivos.
* Integração real com APIs como Telegram / WhatsApp Cloud.
* **Prometheus + Grafana** completo.
* Métricas detalhadas, incluindo latência por estágio de processamento.
* Suporte ao estado de mensagem **`READ`**.
* **Tracing OpenTelemetry** para observabilidade.
* Deduplicação avançada e **Sharding dinâmico** do MongoDB.
* Uso de Raft/etcd para metadados críticos.

---

## 📄 Licença

Este projeto está licenciado sob a **MIT License**.
