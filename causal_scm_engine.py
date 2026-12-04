import os
import json
import sys
import hashlib
import numpy as np
from confluent_kafka import Consumer, Producer, KafkaError
from database import get_neo4j_driver

KAFKA_URL = os.getenv("KAFKA_BROKER", "kafka:29092")
neo4j_driver = get_neo4j_driver()

consumer = Consumer({
    'bootstrap.servers': KAFKA_URL,
    'group.id': 'scm-engine-group-v4',
    'auto.offset.reset': 'earliest',
    'enable.auto.commit': False
})
consumer.subscribe(["causal_inference_jobs"])
producer_next = Producer({'bootstrap.servers': KAFKA_URL, 'acks': 1})

CYPHER_GRAVAR_CAUSA = """
MERGE (ae_alvo:anomalyevent {id: $anomaly_id})
MATCH (comp_causa:componente {id: $componente_causa})
MERGE (ae_causa:anomalyevent {id: "ANOMALIA_CAUSA_" + $componente_causa + "_" + toString($timestamp_ms)})
ON CREATE SET
    ae_causa.timestamp = toInteger($timestamp_ms) - ($lag_steps * 10000),
    ae_causa.metric_or_log_template = $metrica_causa,
    ae_causa.status = "derived"
MERGE (ae_causa)-[:AFETOU]->(comp_causa)
MERGE (ae_alvo)-[r:CAUSADO_POR]->(ae_causa)
SET r.confidence_score = toFloat($psi_scm),
    r.temporal_lag_steps = toInteger($lag_steps),
    r.eccf = toFloat($eccf),
    r.phi_dir = toFloat($phi_dir)
"""

def z_score(arr: np.ndarray) -> np.ndarray:
    std = np.std(arr)
    if std < 1e-9:
        return np.zeros_like(arr)
    return (arr - np.mean(arr)) / std

def encontrar_lag_otimo(x: np.ndarray, y: np.ndarray, l_max: int = 3) -> int:
    """Equação 5.5: Maximização da correlação cruzada deslocada."""
    melhor_l = 0
    maior_corr = -1.0
    for l in range(l_max + 1):
        if l == 0:
            x_shift, y_aligned = x, y
        else:
            x_shift, y_aligned = x[:-l], y[l:]
        if len(x_shift) < 5 or np.std(x_shift) < 1e-9 or np.std(y_aligned) < 1e-9:
            continue
        corr = abs(float(np.corrcoef(x_shift, y_aligned)[0, 1]))
        if corr > maior_corr:
            maior_corr = corr
            melhor_l = l
    return melhor_l

def calcular_hsic_rbf(a: np.ndarray, b: np.ndarray) -> float:
    """Critério de Independência de Hilbert-Schmidt (HSIC) com Kernel RBF."""
    n = len(a)
    if n < 5:
        return 0.0
    a = a.reshape(-1, 1)
    b = b.reshape(-1, 1)
    dist_a = (a - a.T) ** 2
    dist_b = (b - b.T) ** 2
    sigma_a = np.median(dist_a[dist_a > 0]) if np.any(dist_a > 0) else 1.0
    sigma_b = np.median(dist_b[dist_b > 0]) if np.any(dist_b > 0) else 1.0
    K = np.exp(-dist_a / (2.0 * sigma_a))
    L = np.exp(-dist_b / (2.0 * sigma_b))
    H = np.eye(n) - (1.0 / n) * np.ones((n, n))
    Kc = H @ K @ H
    Lc = H @ L @ H
    return float(np.trace(Kc @ Lc) / ((n - 1) ** 2))

def avaliar_candidato_scm(x_raw: np.ndarray, y_raw: np.ndarray, omega_topo: float, alpha: float = 0.1, kappa: float = 5.0):
    """Executa Equações 5.4 a 5.11: Lag, Ridge, HSIC e Contrafactual (Abdução/Ação/Predição)."""
    x = z_score(x_raw)
    y = z_score(y_raw)
    l_star = encontrar_lag_otimo(x, y, l_max=3)

    x_al = x[:-l_star] if l_star > 0 else x
    y_al = y[l_star:] if l_star > 0 else y
    n = len(y_al)

    # Eq. 5.6: Regressão Ridge analítica (X_Pa^T X_Pa + alpha I)^-1 X_Pa^T y
    X_mat = x_al.reshape(-1, 1)
    beta_hat = float(np.linalg.solve(X_mat.T @ X_mat + alpha * np.eye(1), X_mat.T @ y_al)[0])
    eps_y = y_al - beta_hat * x_al

    # Regressão reversa (Y -> X) para assimetria HSIC
    Y_mat = y_al.reshape(-1, 1)
    beta_rev = float(np.linalg.solve(Y_mat.T @ Y_mat + alpha * np.eye(1), Y_mat.T @ x_al)[0])
    eps_x = x_al - beta_rev * y_al

    # Eq. 5.7: Assimetria Direcional HSIC e Fator Contínuo phi_dir
    delta_hsic = calcular_hsic_rbf(y_al, eps_x) - calcular_hsic_rbf(x_al, eps_y)
    phi_dir = float(1.0 / (1.0 + np.exp(-kappa * delta_hsic)))

    # Eq. 5.8 - 5.10: Ciclo Contrafactual no instante crítico da anomalia (último ponto)
    x_anom = float(x_al[-1])
    y_anom = float(y_al[-1])
    eps_anom = y_anom - (beta_hat * x_anom)       # Abdução
    mu_x = 0.0                                    # Linha de base nominal (Z-score)
    y_cf = (beta_hat * mu_x) + eps_anom           # Intervenção do(X_j = mu) e Predição
    eccf = min(1.0, abs(y_anom - y_cf) / (abs(y_anom) + 1e-6))

    # Eq. 5.11: Índice de Confiança Causal Estrutural
    psi_scm = min(1.0, eccf * phi_dir * omega_topo)
    return psi_scm, eccf, phi_dir, l_star

def gerar_hash_grafo(comp_id: str, edges: list) -> str:
    """Gera o identificador determinístico de versão topológica ID_Gt."""
    arestas_ordenadas = sorted([f"{e['from']}->{e['to']}" for e in edges])
    assinatura = f"{comp_id}|" + ";".join(arestas_ordenadas)
    return hashlib.sha256(assinatura.encode('utf-8')).hexdigest()[:16]

print("--- [Camada 2: Causal SCM Engine (Ridge + HSIC + Contrafactual) Ativa] ---")
sys.stdout.flush()

try:
    while True:
        msg = consumer.poll(timeout=1.0)
        if msg is None or msg.error():
            continue
        try:
            payload = json.loads(msg.value().decode('utf-8'))
            candidatos = payload.get("candidates", [])
            edges = payload.get("topological_edges", [])
            comp_alvo_id = payload["componente_id"]
            timestamp_ms = payload["timestamp_ms"]
            serie_alvo = np.array(payload.get("telemetry_snapshot", {}).get("real_time_series_alvo", []), dtype=float)

            id_gt = gerar_hash_grafo(comp_alvo_id, edges)
            payload["graph_version_id"] = id_gt

            melhor_causa = None
            melhor_metrica = "jvm_memory_usage"
            maior_psi = 0.0
            detalhes_melhor = {"eccf": 0.0, "phi_dir": 0.0, "lag": 0}

            if len(serie_alvo) >= 8:
                for cand in candidatos:
                    cand_id = cand["id"]
                    if cand_id == comp_alvo_id:
                        continue
                    serie_cand = np.array(cand.get("real_time_series", []), dtype=float)
                    min_len = min(len(serie_alvo), len(serie_cand))
                    if min_len < 8:
                        continue

                    possui_aresta = any(e["from"] == cand_id and e["to"] == comp_alvo_id for e in edges)
                    omega_topo = 1.25 if possui_aresta else 0.75

                    psi, eccf, phi_dir, lag = avaliar_candidato_scm(
                        serie_cand[-min_len:], serie_alvo[-min_len:], omega_topo
                    )
                    if psi > maior_psi:
                        maior_psi = psi
                        melhor_causa = cand_id
                        melhor_metrica = cand.get("metric", "unknown")
                        detalhes_melhor = {"eccf": eccf, "phi_dir": phi_dir, "lag": lag}

            if melhor_causa and maior_psi >= 0.30:
                with neo4j_driver.session() as session:
                    session.run(
                        CYPHER_GRAVAR_CAUSA,
                        anomaly_id=payload["anomaly_id"],
                        componente_causa=melhor_causa,
                        timestamp_ms=timestamp_ms,
                        lag_steps=detalhes_melhor["lag"],
                        metrica_causa=melhor_metrica,
                        psi_scm=maior_psi,
                        eccf=detalhes_melhor["eccf"],
                        phi_dir=detalhes_melhor["phi_dir"]
                    )
                causa_raiz_final = melhor_causa
            else:
                causa_raiz_final = comp_alvo_id
                maior_psi = 0.50  # Falha intrínseca local

            payload["causal_verdict"] = {
                "root_cause_candidate": causa_raiz_final,
                "psi_scm": float(maior_psi),
                "metric_analyzed": melhor_metrica,
                "details": detalhes_melhor
            }

            producer_next.produce("confidence_estimation_jobs", key=comp_alvo_id, value=json.dumps(payload).encode('utf-8'))
            producer_next.flush()
            consumer.commit(message=msg, asynchronous=False)
            print(f"[CAMADA 2 SCM] Alvo: {comp_alvo_id} | Causa: {causa_raiz_final} | psi_SCM: {maior_psi:.4f} | ID_Gt: {id_gt}")
            sys.stdout.flush()

        except Exception as e:
            print(f"[ERRO CAMADA 2]: {e}")
            sys.stdout.flush()
finally:
    consumer.close()

