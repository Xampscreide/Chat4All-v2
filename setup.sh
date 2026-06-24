#!/bin/bash

# Define o servidor de bootstrap
BOOTSTRAP_SERVER=kafka1:9092

echo "Iniciando loop de espera: testando conexão com o broker..."

# LOOP DE ESPERA
i=0
until /opt/bitnami/kafka/bin/kafka-topics.sh --list --bootstrap-server $BOOTSTRAP_SERVER > /dev/null 2>&1 || [ $i -ge 10 ]
do
  i=$((i+1))
  echo "Aguardando o broker ficar pronto... Tentativa $i"
  sleep 5
done

# Verifica se o loop de espera falhou
if [ $i -ge 10 ]; then
  echo "ERRO: O broker não ficou pronto dentro do tempo limite (10 tentativas). Falha na criação dos tópicos."
  exit 1
fi

echo "Conexão estabelecida. Criando tópicos agora."

# CRIAÇÃO DOS TÓPICOS
/opt/bitnami/kafka/bin/kafka-topics.sh --create --topic messages --partitions 12 --replication-factor 2 --bootstrap-server $BOOTSTRAP_SERVER || true
/opt/bitnami/kafka/bin/kafka-topics.sh --create --topic outbox --partitions 6 --replication-factor 2 --bootstrap-server $BOOTSTRAP_SERVER || true

echo "Criação de tópicos finalizada."