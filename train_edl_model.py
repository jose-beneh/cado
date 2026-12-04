import os
import json
import argparse
import numpy as np
import torch
import torch.nn as nn
import torch.nn.functional as F
from torch.utils.data import TensorDataset, DataLoader

# Deve manter a mesma arquitetura exata do confidence_estimator.py (Camada 3)
NUM_CATEGORIAS_K = 4  # [0: Falha de Rede, 1: Disco I/O, 2: JVM Heap, 3: RPC/Lock]

class RedeNeuralEvidencial(nn.Module):
    """Camada 3: Parametrização de Densidade de Dirichlet de Ordem Superior."""
    def __init__(self, input_dim: int = 5, num_classes: int = NUM_CATEGORIAS_K):
        super().__init__()
        self.num_classes = num_classes
        self.net = nn.Sequential(
            nn.Linear(input_dim, 24),
            nn.ReLU(),
            nn.Linear(24, 16),
            nn.ReLU(),
            nn.Linear(16, num_classes)
        )
        self.softplus = nn.Softplus()

    def forward(self, x: torch.Tensor):
        evidencias = self.softplus(self.net(x))            # e_{k,t} >= 0
        alphas = evidencias + 1.0                          # alpha_{k,t} = e_{k,t} + 1 (Eq. 5.15)
        S_t = torch.sum(alphas, dim=-1, keepdim=True)      # S_t = sum(alpha_{k,t})
        b_kt = evidencias / S_t                            # b_{k,t} = e_{k,t} / S_t (Eq. 5.16)
        u_t = float(self.num_classes) / S_t                # u_t = K / S_t (Eq. 5.16)
        return evidencias, alphas, b_kt, u_t, S_t


def kl_divergence_dirichlet(alpha: torch.Tensor, num_classes: int) -> torch.Tensor:
    """
    Calcula KL(Dir(p | alpha_tilde) || Dir(p | 1)), penalizando evidências espúrias
    em classes incorretas (Sensoy et al., NeurIPS 2018).
    """
    beta = torch.ones((1, num_classes), dtype=torch.float32, device=alpha.device)
    S_alpha = torch.sum(alpha, dim=1, keepdim=True)
    S_beta = torch.sum(beta, dim=1, keepdim=True)

    lnB = torch.lgamma(S_alpha) - torch.sum(torch.lgamma(alpha), dim=1, keepdim=True)
    lnB_uni = torch.sum(torch.lgamma(beta), dim=1, keepdim=True) - torch.lgamma(S_beta)

    dg0 = torch.digamma(S_alpha)
    dg1 = torch.digamma(alpha)

    kl = torch.sum((alpha - beta) * (dg1 - dg0), dim=1, keepdim=True) + lnB + lnB_uni
    return kl


def edl_mse_loss(alphas: torch.Tensor, y_one_hot: torch.Tensor, epoch_num: int, annealing_step: int = 25) -> torch.Tensor:
    """
    Função de Perda Evidencial (Bayes Risk do Erro Quadrático + Regularizador KL).
    """
    S = torch.sum(alphas, dim=1, keepdim=True)
    p_hat = alphas / S

    # Erro quadrático esperado + variância da distribuição de Dirichlet
    err = torch.sum((y_one_hot - p_hat) ** 2, dim=1, keepdim=True)
    var = torch.sum(alphas * (S - alphas) / (S * S * (S + 1.0)), dim=1, keepdim=True)
    loss_mse = err + var

    # Coeficiente de recozimento (annealing) para estabilizar o início do treino
    annealing_coef = min(1.0, float(epoch_num) / float(annealing_step))

    # Remove a evidência da classe verdadeira para penalizar apenas evidências enganosas
    alpha_tilde = y_one_hot + (1.0 - y_one_hot) * alphas
    kl_penalty = annealing_coef * kl_divergence_dirichlet(alpha_tilde, alphas.shape[1])

    return torch.mean(loss_mse + kl_penalty)


def carregar_dataset_chaosblade(jsonl_path: str):
    """
    Lê registros rotulados das campanhas do ChaosBlade no formato JSONL.
    Cada linha deve conter o payload do framework + campo "label_classe" (0..3).
    """
    X_list, y_list = [], []
    with open(jsonl_path, "r", encoding="utf-8") as f:
        for line in f:
            if not line.strip():
                continue
            row = json.loads(line)
            snap = row.get("telemetry_snapshot", {})
            psi_scm = float(row.get("causal_verdict", {}).get("psi_scm", 0.5))
            label = int(row["label_classe"])

            # Mesmo vetor de 5 features utilizado no confidence_estimator.py
            feat = [
                float(snap.get("jvm_memory_usage", 0.0)) / 1e9,
                float(snap.get("log_diversity_raw", 0.0)),
                float(snap.get("trace_errors", 0.0)),
                float(snap.get("trace_latency", 10.0)) / 100.0,
                psi_scm
            ]
            X_list.append(feat)
            y_list.append(label)

    return np.array(X_list, dtype=np.float32), np.array(y_list, dtype=np.int64)


def gerar_dataset_sintetico_hadoop(n_por_classe: int = 300, seed: int = 42):
    """
    Gera dataset calibrado nas escalas físicas do cluster Hadoop (VMs 6GB-10GB RAM)
    para pré-treinamento inicial (bootstrap) antes das campanhas reais.
    Features: [jvm_gb, log_diversity, trace_errors, trace_latency_100ms, psi_scm]
    """
    rng = np.random.default_rng(seed)
    X_data, y_data = [], []

    # Classe 0: Falha de Rede (ChaosBlade network delay/loss) -> Alta latência RPC, erros moderados, JVM normal
    X_c0 = np.column_stack([
        rng.normal(2.2, 0.4, n_por_classe),    # JVM ~2.2 GB
        rng.poisson(4.0, n_por_classe),        # Poucos templates novos
        rng.poisson(12.0, n_por_classe),       # Timeouts RPC
        rng.normal(4.5, 0.8, n_por_classe),    # Latência ~450 ms
        rng.uniform(0.65, 0.95, n_por_classe)  # psi_SCM alto
    ])
    X_data.append(X_c0)
    y_data.append(np.zeros(n_por_classe, dtype=np.int64))

    # Classe 1: Saturação de Disco I/O (ChaosBlade disk burn/fill) -> Explosão de logs HDFS, latência média
    X_c1 = np.column_stack([
        rng.normal(2.5, 0.5, n_por_classe),
        rng.poisson(18.0, n_por_classe),       # Muitos erros de bloco/IOException
        rng.poisson(5.0, n_por_classe),
        rng.normal(2.8, 0.6, n_por_classe),    # Latência ~280 ms
        rng.uniform(0.60, 0.92, n_por_classe)
    ])
    X_data.append(X_c1)
    y_data.append(np.ones(n_por_classe, dtype=np.int64))

    # Classe 2: Estouro de JVM Heap (ChaosBlade jvm oom / cpu load) -> Heap próximo ao limite (5-8GB)
    X_c2 = np.column_stack([
        rng.normal(6.8, 0.7, n_por_classe),    # JVM ~6.8 GB (saturação)
        rng.poisson(11.0, n_por_classe),       # GC overhead / OutOfMemory
        rng.poisson(3.0, n_por_classe),
        rng.normal(1.9, 0.5, n_por_classe),
        rng.uniform(0.70, 0.98, n_por_classe)
    ])
    X_data.append(X_c2)
    y_data.append(np.full(n_por_classe, 2, dtype=np.int64))

    # Classe 3: Contenção de RPC / ZooKeeper Lock -> Muitos erros de trace, baixa diversidade de logs
    X_c3 = np.column_stack([
        rng.normal(2.0, 0.3, n_por_classe),
        rng.poisson(2.0, n_por_classe),
        rng.poisson(25.0, n_por_classe),       # Rajada de falhas RPC
        rng.normal(3.2, 0.7, n_por_classe),
        rng.uniform(0.55, 0.90, n_por_classe)
    ])
    X_data.append(X_c3)
    y_data.append(np.full(n_por_classe, 3, dtype=np.int64))

    X = np.vstack(X_data).astype(np.float32)
    y = np.concatenate(y_data)
    return X, y


def treinar_e_validar(dataset_path: str | None, output_weights: str, epochs: int = 80):
    if dataset_path and os.path.exists(dataset_path):
        print(f"[TREINO EDL] Carregando campanhas reais do ChaosBlade de: {dataset_path}")
        X, y = carregar_dataset_chaosblade(dataset_path)
    else:
        print("[TREINO EDL] Gerando dataset de bootstrap calibrado para o cluster Hadoop...")
        X, y = gerar_dataset_sintetico_hadoop(n_por_classe=400)

    dataset = TensorDataset(torch.tensor(X), torch.tensor(y))
    loader = DataLoader(dataset, batch_size=32, shuffle=True)

    modelo = RedeNeuralEvidencial(input_dim=5, num_classes=NUM_CATEGORIAS_K)
    optimizer = torch.optim.Adam(modelo.parameters(), lr=1e-3, weight_decay=1e-4)

    modelo.train()
    for epoch in range(1, epochs + 1):
        loss_acumulada = 0.0
        for bx, by in loader:
            optimizer.zero_grad()
            _, alphas, _, _, _ = modelo(bx)
            y_one_hot = F.one_hot(by, num_classes=NUM_CATEGORIAS_K).float()
            loss = edl_mse_loss(alphas, y_one_hot, epoch_num=epoch, annealing_step=30)
            loss.backward()
            optimizer.step()
            loss_acumulada += loss.item() * bx.size(0)

        if epoch % 20 == 0 or epoch == 1:
            print(f"Época {epoch:03d}/{epochs:03d} | Perda Evidencial (EDL Loss): {loss_acumulada / len(dataset):.4f}")

    # Salva os pesos treinados
    os.makedirs(os.path.dirname(output_weights), exist_ok=True)
    torch.save(modelo.state_dict(), output_weights)
    print(f"\n[SUCESSO] Pesos salvos em: {output_weights}")

    # Auditoria de Calibração: In-Distribution vs. Open-Set Anomaly (Cenário E4 da Tese)
    modelo.eval()
    with torch.no_grad():
        # Caso conhecido: Saturação de JVM Heap (Classe 2)
        amostra_conhecida = torch.tensor([[7.1, 12.0, 2.0, 1.8, 0.85]], dtype=torch.float32)
        _, _, b_conh, u_conh, _ = modelo(amostra_conhecida)
        tau_conh = 1.0 - float(u_conh.item())

        # Caso inédito (Open-Set): Anomalia fora da distribuição (valores extremos não vistos)
        amostra_inedita = torch.tensor([[15.0, 85.0, 120.0, 25.0, 0.12]], dtype=torch.float32)
        _, _, b_ined, u_ined, _ = modelo(amostra_inedita)
        tau_ined = 1.0 - float(u_ined.item())

    print("\n--- [Auditoria de Segurança da Barreira Assintótica] ---")
    print(f"1. Falha Conhecida (JVM Heap) -> Massas b_k: {[round(v, 3) for v in b_conh.squeeze().tolist()]} | u_t: {u_conh.item():.4f} | tau_t: {tau_conh:.4f} (Modo esperado: auto)")
    print(f"2. Falha Inédita (Open-Set)   -> Massas b_k: {[round(v, 3) for v in b_ined.squeeze().tolist()]} | u_t: {u_ined.item():.4f} | tau_t: {tau_ined:.4f} (Modo esperado: human)")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Treinamento Offline da Rede Neural Evidencial (Camada 3)")
    parser.add_argument("--dataset", type=str, default=None, help="Caminho opcional para arquivo JSONL rotulado do ChaosBlade")
    parser.add_argument("--output", type=str, default="/app/models/edl_dirichlet_weights.pt", help="Caminho de saída dos pesos .pt")
    parser.add_argument("--epochs", type=int, default=80, help="Número de épocas de treinamento")

    args = parser.parse_args()
    treinar_e_validar(args.dataset, args.output, args.epochs)
