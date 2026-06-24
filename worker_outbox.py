# general_worker.py

import os
import importlib.util
import json
import logging
import asyncio
from aiokafka import AIOKafkaConsumer

# --------------------------
# CONFIG
# --------------------------
KAFKA_BOOTSTRAP_SERVERS = os.environ.get('KAFKA_BOOTSTRAP_SERVERS', 'kafka1:9092,kafka2:9092')
KAFKA_TOPIC_MESSAGES = os.environ.get('KAFKA_TOPIC', 'outbox')
CONNECTOR_DIR = 'connectors'
INTERNAL_CHANNEL_NAME = 'internal'

logging.basicConfig(level=logging.INFO, 
                    format='[%(asctime)s] %(name)s - %(levelname)s - %(message)s')
logger = logging.getLogger('GeneralWorker')

LOADED_ADAPTERS = {}

def load_adapters(directory):
    """
    Carrega dinamicamente todos os scripts Python (.py) de um diretório (Função Síncrona).
    """
    logger.info(f"Iniciando carregamento de adaptadores do diretório: {directory}...")
    
    for filename in os.listdir(directory):
        if filename.endswith('.py') and filename != '__init__.py':
            channel_name = filename[:-3] 
            filepath = os.path.join(directory, filename)
            
            try:
                spec = importlib.util.spec_from_file_location(channel_name, filepath)
                if spec and spec.loader:
                    adapter_module = importlib.util.module_from_spec(spec)
                    spec.loader.exec_module(adapter_module)
                    
                    # Chamada Síncrona para connect()
                    if hasattr(adapter_module, 'connect'):
                        success = adapter_module.connect() # Sem 'await'
                            
                        if success:
                            LOADED_ADAPTERS[channel_name] = adapter_module
                            logger.info(f" Adapter '{channel_name}' carregado e conectado.")
                        else:
                            logger.error(f" Adapter '{channel_name}' falhou na conexão.")
                    else:
                        logger.warning(f"⚠ Adapter '{channel_name}' ignorado: não possui o método 'connect()'.")
            
            except Exception as e:
                logger.error(f" Falha ao carregar o adapter '{channel_name}': {e}")
                
    logger.info(f"Carregamento finalizado. Adaptadores ativos: {list(LOADED_ADAPTERS.keys())}")

async def run_worker():
    """
    Inicializa o consumidor Kafka e processa as mensagens (Função Assíncrona).
    """
    # ... (Inicialização do Consumer AIOKafkaConsumer) ...
    consumer = AIOKafkaConsumer(
        KAFKA_TOPIC_MESSAGES,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        auto_offset_reset='earliest',
        enable_auto_commit=True,
        group_id='general-connector-worker-group',
        value_deserializer=lambda x: json.loads(x.decode('utf-8'))
    )

    try:
        await consumer.start()
        logger.info(f" Conectado ao Kafka em {KAFKA_BOOTSTRAP_SERVERS}. Consumindo do tópico '{KAFKA_TOPIC_MESSAGES}'.")
        
        async for kafka_msg in consumer:
            message_data = kafka_msg.value
            logger.info(f"\n[WORKER] Recebido mensagem Kafka: {message_data.get('message_id', 'N/A')}")
            
            all_channels = message_data.get('channels', [])
            channels_to_process = [
                c for c in all_channels 
                if c != INTERNAL_CHANNEL_NAME
            ]
            
            if not channels_to_process:
                 logger.warning("[WORKER] Mensagem não possui canais de destino externos para processar.")
                 continue

            for channel in channels_to_process:
                adapter = LOADED_ADAPTERS.get(channel)
                
                if adapter:
                    logger.info(f"[WORKER] Chamando sendMessage() para o canal: {channel}")
                    
                    if hasattr(adapter, 'sendMessage'):
                        adapter.sendMessage(message_data) 
                    else:
                        logger.warning(f" Adapter '{channel}' não possui o método 'sendMessage()'.")
                        
                else:
                    logger.warning(f"[WORKER] Nenhum conector encontrado para o canal: '{channel}'. Ignorando.")

    except Exception as e:
        logger.error(f" Erro fatal no Worker: {e}")
    finally:
        await consumer.stop()
        logger.info("Worker parado.")


if __name__ == '__main__':
    # Chamada síncrona do load_adapters
    load_adapters(CONNECTOR_DIR)
    
    if LOADED_ADAPTERS:
        # Inicia o loop assíncrono do Worker
        asyncio.run(run_worker())
    else:
        logger.error(" O Worker não será iniciado pois nenhum adaptador foi carregado com sucesso.")