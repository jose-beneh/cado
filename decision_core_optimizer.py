import os
import json
import sys
import requests
from confluent_kafka import Consumer, Producer

KAFKA_URL = os.getenv("KAFKA_BROKER", "kafka:29092")
OLLAMA_URL = os.getenv("OLLAMA_URL", "http://ollama:11434/api/generate")
GEMMA_MODEL = os.getenv("GEMMA_MODEL", "gemma2:2b")
LAMBDA_STATE_FILE = os.getenv("LAMBDA_STATE_FILE", "/app/var/state/lambda_dual.json")

consumer = Consumer({
    'bootstrap.servers': KAFKA_URL,
    'group.id': 'decision-core-group-v1',
    'auto.offset.reset': 'earliest',
    'enable.auto.commit': False
})
consumer.subscribe(["decision_core_jobs"])
producer_next = Producer({'bootstrap.servers': KAFKA_URL, 'acks': 1})

# Catálogo Governado de Ações (Runbooks com Recompensa R(s,a) e Custo Base C(s,a) em)
CATALOGO_ACOES = {
    "a_0_escalar_humano": {"desc": "Manter observação e escalar diagnóstico ao operador (Ação Slater)", "R": 0.15, "C": 0.00},
    "a_1_limpar_cache_gc": {"desc": "Forçar Garbage Collection e limpeza de buffers locais", "R": 0.65, "C": 0.15},
    "a_2_rebalancear_yarn": {"desc": "Rebalancear contêineres YARN no NodeManager afetado", "R": 0.80, "C": 0.35},
    "a_3_reiniciar_daemon": {"desc": "Reiniciar serviço Hadoop afetado via API Ambari", "R": 0.95, "C": 0.75}
}

def ler_lambda_atual() -> float:
    if os.path.exists(LAMBDA_STATE_FILE):
        try:
            with open(LAMBDA_STATE_FILE, "r") as f:
                return float(json.load(f).get("lambda_t", 0.5))
        except Exception:
            pass
    return 0.5

def sintetizar_acoes_candidatas_gemma(causa_raiz: str, psi_scm: float, evidencias: dict) -> tuple[list, str]:
    """Propositor Generativo (RAG/LLM) restrito ao subgrafo causal isolado."""
    prompt = (
        f"Você é um engenheiro SRE especialista em Apache Hadoop. "
        f"Causa raiz isolada pelo modelo causal: {causa_raiz} (confiança causal={psi_scm:.2f}). "
        f"Logs críticos: {json.dumps(evidencias.get('logs_janela', [])[:3])}. "
        f"Escolha até 2 IDs de ações válidas dentre: {list(CATALOGO_ACOES.keys())} e gere uma explicação curta em 2 frases. "
        f"Responda estritamente em JSON: {{\"acoes\": [\"id1\"], \"explicacao\": \"texto\"}}"
    )
    try:
        resp = requests.post(
            OLLAMA_URL,
            json={"model": GEMMA_MODEL, "prompt": prompt, "stream": False, "format": "json"},
            timeout=3.5
        )
        if resp.status_code == 200:
            dados = json.loads(resp.json().get("response", "{}"))
            candidatas = [a for a in dados.get("acoes", []) if a in CATALOGO_ACOES]
            explicacao = dados.get("explicacao", "Diagnóstico causal estrutural gerado.")
            if "a_0_escalar_humano" not in candidatas:
                candidatas.append("a_0_escalar_humano") # Garante Condição de Slater (C = 0 < d)
            return candidatas, explicacao
    except Exception as ex:
        print(f"[AVISO LLM FALLBACK] Timeout ou falha no Ollama: {ex}")
    return ["a_0_escalar_humano", "a_1_limpar_cache_gc"], "Plano de contenção padrão acionado por fallback."

print("--- [Camada 4: Núcleo de Decisão Central (Gemma + CMDP Lagrangiano) Ativo] ---")
sys.stdout.flush()

try:
    while True:
        msg = consumer.poll(timeout=1.0)
        if msg is None or msg.error():
            continue
        try:
            payload = json.loads(msg.value().decode('utf-8'))
            comp_id = payload["componente_id"]
            veredito_scm = payload.get("causal_verdict", {})
            conf_edl = payload.get("confidence_metrics", {})
            evidencias = payload.get("EVIDENCIAS_SEMANTICAS", {})

            tau_t = float(conf_edl.get("analytical_confidence_tau", 0.01))
            lambda_t = ler_lambda_atual()

            # 1. Síntese semântica do espaço reduzido A_cand
            a_cand, explicacao_rca = sintetizar_acoes_candidatas_gemma(
                veredito_scm.get("root_cause_candidate", comp_id),
                float(veredito_scm.get("psi_scm", 0.0)),
                evidencias
            )

            # 2. Otimizador Primal Local (Eq. 5.14 e Eq. 5.17): argmax [R(s,a) - lambda_t * (C(s,a)/tau_t)]
            melhor_acao = "a_0_escalar_humano"
            melhor_valor_lagrangiano = -float("inf")
            avaliacoes = {}

            for acao_id in a_cand:
                info = CATALOGO_ACOES[acao_id]
                custo_modificado = info["C"] / tau_t  # Eq. 5.17: Barreira assintótica
                valor_objetivo = info["R"] - (lambda_t * custo_modificado)  # Eq. 5.14
                avaliacoes[acao_id] = {
                    "R": info["R"],
                    "C_base": info["C"],
                    "C_prime": round(custo_modificado, 4),
                    "lagrangian_score": round(valor_objetivo, 4)
                }
                if valor_objetivo > melhor_valor_lagrangiano:
                    melhor_valor_lagrangiano = valor_objetivo
                    melhor_acao = acao_id

            payload["decision_core"] = {
                "lambda_t_used": round(lambda_t, 4),
                "candidate_actions_Acand": a_cand,
                "evaluations": avaliacoes,
                "optimal_action_a_star": melhor_acao,
                "action_description": CATALOGO_ACOES[melhor_acao]["desc"],
                "semantic_explanation": explicacao_rca
            }

            producer_next.produce("safety_gating_jobs", key=comp_id, value=json.dumps(payload).encode('utf-8'))
            producer_next.flush()
            consumer.commit(message=msg, asynchronous=False)
            print(f"[CAMADA 4 CMDP] Comp: {comp_id} | a*: {melhor_acao} | lambda_t: {lambda_t:.3f} | tau_t: {tau_t:.3f}")
            sys.stdout.flush()

        except Exception as e:
            print(f"[ERRO CAMADA 4]: {e}")
            sys.stdout.flush()
finally:
    consumer.close()

