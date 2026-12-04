import os
import json
import sys
import time
import requests
from confluent_kafka import Consumer

KAFKA_URL = os.getenv("KAFKA_BROKER", "kafka:29092")
VICTORIAMETRICS_URL = os.getenv("VICTORIAMETRICS_URL", "http://victoriametrics:8428/api/v1/query")
LAMBDA_STATE_FILE = os.getenv("LAMBDA_STATE_FILE", "/app/var/state/lambda_dual.json")

ETA_LR = float(os.getenv("LAMBDA_LEARNING_RATE", "0.08"))  # Taxa de aprendizado dual eta
TETO_CONFORMIDADE_D = float(os.getenv("SLA_COST_CEILING_D", "0.35"))  # Teto d

consumer = Consumer({
    'bootstrap.servers': KAFKA_URL,
    'group.id': 'feedback-lambda-group-v1',
    'auto.offset.reset': 'earliest',
    'enable.auto.commit': False
})
consumer.subscribe(["post_intervention_feedback"])

def carregar_lambda() -> float:
    if os.path.exists(LAMBDA_STATE_FILE):
        try:
            with open(LAMBDA_STATE_FILE, "r") as f:
                return float(json.load(f).get("lambda_t", 0.5))
        except Exception:
            pass
    return 0.5

def salvar_lambda(novo_lambda: float, c_real: float):
    os.makedirs(os.path.dirname(LAMBDA_STATE_FILE), exist_ok=True)
    with open(LAMBDA_STATE_FILE, "w") as f:
        json.dump({
            "lambda_t": round(novo_lambda, 6),
            "last_observed_cost_Ct": round(c_real, 6),
            "updated_at_ms": int(time.time() * 1000)
        }, f, indent=2)

def medir_custo_real_pos_acao(payload: dict) -> float:
    """Mensura C_t observado após a intervenção (degradação de latência / overhead)."""
    exec_info = payload.get("execution_governance", {})
    if exec_info.get("mode_mt") == "human":
        return 0.05  # Custo residual mínimo de escalada consultiva

    lat_antes = float(payload.get("telemetry_snapshot", {}).get("trace_latency", 10.0))
    try:
        resp = requests.get(VICTORIAMETRICS_URL, params={"query": "up"}, timeout=1.5)
        saude_cluster = 1.0 if resp.status_code == 200 else 0.0
    except Exception:
        saude_cluster = 0.5

    # Normaliza o custo observado em [0, 1] combinando latência residual e disponibilidade
    custo_latencia = min(1.0, lat_antes / 500.0)
    custo_indisponibilidade = 1.0 - saude_cluster
    return min(1.0, 0.6 * custo_latencia + 0.4 * custo_indisponibilidade)

print("--- [Camada 6: Avaliador de Realimentação e Atualizador Dual Lambda Ativo] ---")
sys.stdout.flush()

try:
    while True:
        msg = consumer.poll(timeout=1.0)
        if msg is None or msg.error():
            continue
        try:
            payload = json.loads(msg.value().decode('utf-8'))
            comp_id = payload["componente_id"]

            # Aguarda janela curta de estabilização pós-ação antes de mensurar C_t
            time.sleep(2.0)
            c_t_real = medir_custo_real_pos_acao(payload)
            lambda_atual = carregar_lambda()

            # Eq. 5.18: Descida de subgradiente online projetada: lambda_{t+1} = [lambda_t + eta * (C_t - d)]+
            lambda_proximo = max(0.0, lambda_atual + ETA_LR * (c_t_real - TETO_CONFORMIDADE_D))
            salvar_lambda(lambda_proximo, c_t_real)

            consumer.commit(message=msg, asynchronous=False)
            print(f"[CAMADA 6 DUAL] Comp: {comp_id} | C_t real: {c_t_real:.4f} (d={TETO_CONFORMIDADE_D}) | lambda: {lambda_atual:.4f} -> {lambda_proximo:.4f}")
            sys.stdout.flush()

        except Exception as e:
            print(f"[ERRO CAMADA 6]: {e}")
            sys.stdout.flush()
finally:
    consumer.close()

