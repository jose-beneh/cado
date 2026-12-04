# ============================================================================
# ESTÁGIO 1: BUILDER (Compilação isolada do River com Rust)
# ============================================================================
FROM python:3.10-slim AS builder

RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    curl \
    librdkafka-dev \
    git \
    && rm -rf /var/lib/apt/lists/*

# CORREÇÃO: URL direta do instalador Unix para evitar redirecionamento de tela
RUN curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y
ENV PATH="/root/.cargo/bin:${PATH}"

WORKDIR /build
RUN pip install --upgrade pip setuptools wheel

RUN pip wheel --no-cache-dir --wheel-dir=/build/wheels \
    river \
    confluent-kafka \
    neo4j \
    opentelemetry-proto \
    requests \
    numpy

# ============================================================================
# ESTÁGIO 2: RUNTIME (Imagem final padronizada e autossuficiente)
# ============================================================================
FROM python:3.10-slim


RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    librdkafka1 \
    && rm -rf /var/lib/apt/lists/*

/
WORKDIR /app


# Instala as dependências pré-compiladas trazidas do builder
COPY --from=builder /build/wheels /wheels
RUN pip install --no-index --find-links=/wheels /wheels/* && rm -rf /wheels
RUN pip install --no-cache-dir confluent-kafka neo4j drain3 opentelemetry-proto

# Instala o PyTorch (versão leve para CPU)
RUN pip install --no-cache-dir torch --index-url https://download.pytorch.org/whl/cpu


# Incorporação estática dos scripts conforme padrão de design
COPY database.py .
COPY drain3.ini .
COPY log_consumer.py .
COPY trace_consumer.py .
COPY hst_multimodal_detector.py .
COPY graph_anomaly_persister.py .
COPY candidate_extractor.py . 
COPY causal_scm_engine.py . 
#COPY confidence_estimator.py .
#COPY decision_core_optimizer.py .
#COPY cognitive_safety_gate.py .
#COPY feedback_lambda_updater.py .
#COPY evidential_gating_optimizer.py .
#COPY agentic_remediation_engine.py .
#COPY train_edl_model.py .

ENV PYTHONUNBUFFERED=1
ENV PYTHONDONTWRITEBYTECODE=1

