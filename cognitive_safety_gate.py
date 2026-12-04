import os
import json
import sys
import time
import hashlib
from confluent_kafka import Consumer, Producer
from database import get_neo4j_driver

KAFKA_URL = os.getenv("KAFKA_BROKER", "kafka:29092")
TAU_STAR = float(os.getenv("TAU_STAR_THRESHOLD", "0.45"))  # Limiar crítico tau*
neo4j_driver = get_neo4j_driver()

consumer = Consumer({
    'bootstrap.servers': KAFKA_URL,
    'group.id': 'safety-gate-group-v1',
    'auto.offset.reset': 'earliest',
    'enable.auto.commit': False
})
consumer.subscribe(["safety_gating_jobs"])
producer_feedback = Producer({'bootstrap.servers': KAFKA_URL, 'acks': 1})

CYPHER_CHECK_TOPOLOGIA = """
MATCH (comp_alvo:componente {id: $comp_id})
OPTIONAL MATCH (comp_alvo)-[:DEPENDS_ON|CHAMA_REDE|REPORTA_SERVICO_A|REPORTA_RECURSOS_A*1..2]-(vizinho:componente)
WITH collect(DISTINCT vizinho) + comp_alvo AS nos
OPTIONAL MATCH (origem:componente)-[r:DEPENDS_ON|REPORTA_SERVICO_A|REPORTA_RECURSOS_A]->(destino:componente)
WHERE origem IN nos AND destino IN nos
RETURN DISTINCT origem.id AS edge_from, destino.id AS edge_to
"""

def verificar_consistencia_grafo(comp_id: str, id_gt_esperado: str) -> bool:
    """Valida valid(ID_Gt) consultando a topologia ativa no Neo4j."""
    with neo4j_driver.session() as session:
        res = session.run(CYPHER_CHECK_TOPOLOGIA, comp_id=comp_id)
        arestas = sorted([f"{r['edge_from']}->{r['edge_to']}" for r in res if r["edge_from"] and r["edge_to"]])
    assinatura = f"{comp_id}|" + ";".join(arestas)
    id_gt_atual = hashlib.sha256(assinatura.encode('utf-8')).hexdigest()[:16]
    return id_gt_atual == id_gt_esperado

def executar_remediacao_agencia(acao_id: str, comp_alvo: str) -> bool:
    """Despacho via protocolo de ferramentas (MCP / Ambari REST API)."""
    print(f"   >>> [EXECUTOR AGÊNTICO] Executando '{acao_id}' sobre '{comp_alvo}'...")
    # Aqui entra a chamada MCP / Ambari API correspondente ao runbook
    time.sleep(0.1)
    return True

print(f"--- [Camada 5: Barreira Cognitiva e Execução Segura (tau* = {TAU_STAR}) Ativa] ---")
sys.stdout.flush()

try:
    while True:
        msg = consumer.poll(timeout=1.0)
        if msg is None or msg.error():
            continue
        try:
            payload = json.loads(msg.value().decode('utf-8'))
            comp_id = payload["componente_id"]
            id_gt = payload.get("graph_version_id", "")
            tau_t = float(payload.get("confidence_metrics", {}).get("analytical_confidence_tau", 0.0))
            acao_otima = payload.get("decision_core", {}).get("optimal_action_a_star", "a_0_escalar_humano")
            causa_raiz = payload.get("causal_verdict", {}).get("root_cause_candidate", comp_id)

            grafo_valido = verificar_consistencia_grafo(comp_id, id_gt)

            # Eq. 5.19: Chaveamento determinístico m_t
            if tau_t >= TAU_STAR and grafo_valido and acao_otima != "a_0_escalar_humano":
                modo_m_t = "auto"
                sucesso_exec = executar_remediacao_agencia(acao_otima, causa_raiz)
            else:
                modo_m_t = "human"
                sucesso_exec = False
                motivo = "Incerteza Epistêmica (tau_t < tau*)" if tau_t < TAU_STAR else (
                    "Deriva Topológica (ID_Gt inválido)" if not grafo_valido else "Ação Conservadora Selecionada"
                )
                print(f"   >>> [MODO ASSISTIDO m_t=human] Bloqueio seguro acionado ({motivo}). Trilha enviada ao operador.")

            payload["execution_governance"] = {
                "mode_mt": modo_m_t,
                "graph_consistent": grafo_valido,
                "executed": sucesso_exec,
                "execution_timestamp_ms": int(time.time() * 1000)
            }

            producer_feedback.produce("post_intervention_feedback", key=comp_id, value=json.dumps(payload).encode('utf-8'))
            producer_feedback.flush()
            consumer.commit(message=msg, asynchronous=False)
            print(f"[CAMADA 5 GATE] Comp: {comp_id} | m_t: {modo_m_t} | Grafo OK: {grafo_valido}")
            sys.stdout.flush()

        except Exception as e:
            print(f"[ERRO CAMADA 5]: {e}")
            sys.stdout.flush()
finally:
    consumer.close()

