import os
import json
import sys
import torch
import torch.nn as nn
from confluent_kafka import Consumer, Producer

KAFKA_URL = os.getenv("KAFKA_BROKER", "kafka:29092")
WEIGHTS_PATH = os.getenv("EDL_WEIGHTS_PATH", "/app/models/edl_dirichlet_weights.pt")
NUM_CATEGORIAS_K = 4  # [0: Rede, 1: Disco I/O, 2: JVM Heap, 3: RPC/Lock]

consumer = Consumer({
    'bootstrap.servers': KAFKA_URL,
    'group.id': 'confidence-estimator-group-v1',
    'auto.offset.reset': 'earliest',
    'enable.auto.commit': False
})
consumer.subscribe(["confidence_estimation_jobs"])
producer_next = Producer({'bootstrap.servers': KAFKA_URL, 'acks': 1})

class RedeNeuralEvidencial(nn.Module):
    """Camada 3: Parametrização de Densidade de Dirichlet de Ordem Superior."""
    def __init__(self, input_dim: int = 5, num_classes: int = NUM_CATEGORIAS_K):
        super().__init__()
        self.net = nn.Sequential(
            nn.Linear(input_dim, 24),
            nn.ReLU(),
            nn.Linear(24, 16),
            nn.ReLU(),
            nn.Linear(16, num_classes)
        )
        self.softplus = nn.Softplus()

    def forward(self, x: torch.Tensor):
        evidencias = self.softplus(self.net(x))      # e_{k,t} >= 0
        alphas = evidencias + 1.0                    # alpha_{k,t} = e_{k,t} + 1 (Eq. 5.15)
        S_t = torch.sum(alphas, dim=-1, keepdim=True) # S_t = sum(alpha_{k,t})
        b_kt = evidencias / S_t                      # b_{k,t} = e_{k,t} / S_t (Eq. 5.16)
        u_t = float(self.net[-1].out_features) / S_t # u_t = K / S_t (Eq. 5.16)
        return b_kt, u_t, S_t

modelo_edl = RedeNeuralEvidencial()
if os.path.exists(WEIGHTS_PATH):
    modelo_edl.load_state_dict(torch.load(WEIGHTS_PATH, map_location="cpu"))
    print(f"[CAMADA 3] Pesos EDL carregados de {WEIGHTS_PATH}")
else:
    print("[AVISO CAMADA 3] Pesos EDL não encontrados. Operando em regime conservador (alta incerteza open-set).")
modelo_edl.eval()

print("--- [Camada 3: Confidence Estimation Layer (EDL) Ativa] ---")
sys.stdout.flush()

try:
    while True:
        msg = consumer.poll(timeout=1.0)
        if msg is None or msg.error():
            continue
        try:
            payload = json.loads(msg.value().decode('utf-8'))
            comp_id = payload["componente_id"]
            snap = payload.get("telemetry_snapshot", {})
            psi_scm = float(payload.get("causal_verdict", {}).get("psi_scm", 0.0))

            features = torch.tensor([[
                float(snap.get("jvm_memory_usage", 0.0)) / 1e9,
                float(snap.get("log_diversity_raw", 0.0)),
                float(snap.get("trace_errors", 0.0)),
                float(snap.get("trace_latency", 10.0)) / 100.0,
                psi_scm
            ]], dtype=torch.float32)

            with torch.no_grad():
                b_kt, u_t_tensor, S_t_tensor = modelo_edl(features)

            u_t = float(u_t_tensor.item())
            tau_t = max(1e-4, 1.0 - u_t)
            beliefs = [round(float(v), 4) for v in b_kt.squeeze(0).tolist()]

            payload["confidence_metrics"] = {
                "belief_masses_bk": beliefs,
                "dirichlet_strength_S": round(float(S_t_tensor.item()), 4),
                "epistemic_uncertainty_u": round(u_t, 4),
                "analytical_confidence_tau": round(tau_t, 4)
            }

            producer_next.produce("decision_core_jobs", key=comp_id, value=json.dumps(payload).encode('utf-8'))
            producer_next.flush()
            consumer.commit(message=msg, asynchronous=False)
            print(f"[CAMADA 3 EDL] Comp: {comp_id} | u_t: {u_t:.4f} | tau_t: {tau_t:.4f}")
            sys.stdout.flush()

        except Exception as e:
            print(f"[ERRO CAMADA 3]: {e}")
            sys.stdout.flush()
finally:
    consumer.close()

