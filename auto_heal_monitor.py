#!/usr/bin/env python3
import docker
import time
from datetime import datetime

# ==========================================================
# CONFIGURAÇÃO MÍNIMA (só o que você pode querer mudar)
# ==========================================================

# Containers que são "one-shot" / init-only → nunca tenta reviver
BLACKLIST = {
    "init", "migrate", "migration", "setup", "seed", "backup",
    "db-init", "redis-init", "createbuckets", "flyway", "liquibase"
}

# Tempo entre checagens
INTERVALO = 30

# ==========================================================
client = docker.from_env()
api = client.api

# Tabela dinâmica: serviço → número de réplicas que devem existir
REPLICAS_DESEJADAS = {}

# Stack ou projeto detectado automaticamente
STACK_NAME = None

def detectar_stack_ou_projeto():
    """Tenta descobrir automaticamente se estamos em stack ou compose"""
    global STACK_NAME
    visto = set()
    for c in client.containers.list(all=True, limit=20):
        labels = c.labels or {}
        stack = labels.get("com.docker.stack.namespace")
        projeto = labels.get("com.docker.compose.project")
        nome = stack or projeto
        if nome and nome not in visto:
            visto.add(nome)
            # pega o primeiro que encontrar (quase sempre é o certo)
            STACK_NAME = nome
            print(f"Ambiente detectado automaticamente: {STACK_NAME}")
            return
    print("Nenhum stack/compose detectado → modo apenas restart (sem scale)")

def nome_base(container_name: str) -> str | None:
    """Extrai o nome lógico do serviço (remove sufixos, hash, prefixos)"""
    n = container_name.lower().replace("/", "_")

    # Remove prefixo de stack se existir
    if STACK_NAME:
        prefix = f"{STACK_NAME.lower()}_"
        if n.startswith(prefix):
            n = n[len(prefix):]

    # Remove sufixos comuns de réplicas
    for suf in ["-1","-2","-3","-4","-5","-6", ".1",".2",".3",".4",".5",".6"]:
        if n.endswith(suf):
            n = n[:-len(suf)]
            break

    # Remove hash aleatório do swarm (ex: .abc123xyz)
    if "." in n.split("_")[-1]:
        partes = n.split("_")
        n = "_".join(partes[:-1]) if len(partes) > 1 else partes[0]

    n = n.rstrip("-_.")

    # Ignora blacklist
    if any(bad in n for bad in BLACKLIST):
        return None

    return n or None

def descobrir_servicos():
    print("Descobrindo serviços e quantidade atual de réplicas...")
    contagem = {}
    todos_containers = client.containers.list(all=True)

    for c in todos_containers:
        base = nome_base(c.name)
        if base:
            contagem[base] = contagem.get(base, 0) + 1

    global REPLICAS_DESEJADAS
    REPLICAS_DESEJADAS = contagem

    if not REPLICAS_DESEJADAS:
        print("Nenhum serviço encontrado para monitorar.")
        exit(0)

    print("Serviços que serão mantidos vivos:")
    for svc, qtd in REPLICAS_DESEJADAS.items():
        print(f"  → {svc:20} → {qtd} réplica(s)")
    print("-" * 60)

def containers_do_servico(servico: str):
    return [c for c in client.containers.list(all=True) if nome_base(c.name) == servico]

def contar_running(servico: str):
    return sum(1 for c in containers_do_servico(servico) if c.status == "running")

def restart_container(c):
    print(f"   → Reiniciando {c.name} [{c.status}]...", end="")
    try:
        c.restart(timeout=15)
        print(" OK")
    except Exception as e:
        print(f" ERRO → {e}")

def tentar_scale_up(servico: str, desejado: int):
    if not STACK_NAME:
        return False
    service_name = f"{STACK_NAME}_{servico}"
    try:
        api.scale_service(service_name, desejado)
        print(f"   → Scale executado: {service_name} = {desejado}")
        return True
    except Exception as e:
        print(f"   → Falha no scale: {e}")
        return False

def auto_heal():
    print(f"\n{datetime.now().strftime('%Y-%m-%d %H:%M:%S')} - Verificação automática")

    for servico, desejado in REPLICAS_DESEJADAS.items():
        containers = containers_do_servico(servico)
        running = contar_running(servico)

        print(f"  {servico:20} | Desejado: {desejado} | Running: {running}/{len(containers)}", end="")

        if running >= desejado:
            print(" → OK")
            continue

        print(f" → FALTANDO ({running}/{desejado})", end="")

        # 1. Tenta reviver os mortos
        mortos = [c for c in containers if c.status not in ["running", "restarting"]]
        if mortos:
            print(f" → {len(mortos)} morto(s)", end="")
            for c in mortos:
                restart_container(c)
            time.sleep(10)

        # Recalcula
        running_apos_restart = contar_running(servico)
        if running_apos_restart >= desejado:
            print(f" → RECUPERADO! ({running_apos_restart}/{desejado})")
            continue

        # 2. Se ainda falta → scale
        if STACK_NAME:
            print(f" → Ainda faltando → tentando scale...")
            tentar_scale_up(servico, desejado)
        else:
            print(f" → Scale não disponível (sem stack detectado)")

    print("-" * 70)

# ======================= MAIN =======================
if __name__ == "__main__":
    print("=" * 65)
    print("     AUTO HEAL MONITOR — 100% AUTOMÁTICO E ZERO CONFIG     ")
    print("=" * 65)

    detectar_stack_ou_projeto()
    descobrir_servicos()

    print(f"\nIniciando monitoramento a cada {INTERVALO}s (Ctrl+C para parar)\n")
    try:
        while True:
            auto_heal()
            time.sleep(INTERVALO)
    except KeyboardInterrupt:
        print("\nMonitor parado pelo usuário. Tudo de bom!")