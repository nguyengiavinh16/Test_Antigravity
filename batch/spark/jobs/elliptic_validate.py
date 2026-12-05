"""
FILE: batch/spark/jobs/elliptic_validate.py
THUỘC PHẦN: Người 4 – Batch, Lakehouse & Graph (Kiểm chứng học thuật trên Elliptic)

NÓ LÀM GÌ:
    Kiểm chứng độ chính xác của thuật toán lan truyền vết bẩn (`batch/graph/taint.py`)
    trên bộ dữ liệu chuẩn học thuật Elliptic Bitcoin (hoặc đồ thị AML giả lập khi
    chạy `--demo` offline), so sánh ROC-AUC, PR-AUC và Precision@k với baseline đơn giản
    "chỉ xét hàng xóm cách 1 bước (1-hop)".

VÌ SAO CẦN:
    Project brief mục 3.4 & mục 6 (Output O3) yêu cầu: *"Trên Elliptic: AUC hoặc
    precision tốt hơn baseline đơn giản"*. File này cung cấp bằng chứng định lượng
    để chứng minh thuật toán graph thực sự phát hiện được rửa tiền qua nhiều bước nhảy.

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào: thư mục Elliptic CSV (`elliptic_txs_edgelist.csv`, `elliptic_txs_classes.csv`)
               hoặc chế độ `--demo`.
    - Đầu ra : `reports/elliptic_validation.json` và `reports/elliptic_validation.md`.

CÁCH CHẠY:
    python -m batch.spark.jobs.elliptic_validate --demo
    python -m batch.spark.jobs.elliptic_validate --elliptic-dir ./data/elliptic
"""

from __future__ import annotations

import argparse
import csv
import json
import logging
from pathlib import Path
import random
from typing import Any, Iterable, Mapping

from batch.graph.taint import Edge, compute_wallet_risk
from common.log import setup_logging
from common.timeutils import now_iso

log = logging.getLogger(__name__)
REPORTS_DIR = Path(__file__).resolve().parents[3] / "reports"


def _compute_auc_metrics(y_true: list[int], y_score: list[float]) -> tuple[float, float]:
    """Tính ROC-AUC và PR-AUC bằng scikit-learn nếu có, hoặc tích phân hình thang thuần Python."""
    if not y_true or sum(y_true) == 0 or sum(y_true) == len(y_true):
        return 0.5, 0.0
    try:
        from sklearn.metrics import average_precision_score, roc_auc_score

        return round(float(roc_auc_score(y_true, y_score)), 4), round(
            float(average_precision_score(y_true, y_score)), 4
        )
    except Exception:
        paired = sorted(zip(y_score, y_true), key=lambda kv: kv[0], reverse=True)
        pos_tot = sum(y_true)
        neg_tot = len(y_true) - pos_tot
        tp = fp = 0
        roc = pr = prev_fpr = prev_tpr = prev_rec = 0.0
        for _score, label in paired:
            if label == 1:
                tp += 1
            else:
                fp += 1
            tpr = tp / pos_tot
            fpr = fp / neg_tot
            prec = tp / (tp + fp)
            roc += (fpr - prev_fpr) * (tpr + prev_tpr) * 0.5
            pr += (tpr - prev_rec) * prec
            prev_fpr, prev_tpr, prev_rec = fpr, tpr, tpr
        return round(roc, 4), round(pr, 4)


def _precision_at_k(y_true: list[int], y_score: list[float], k: int) -> float:
    if not y_true or k <= 0:
        return 0.0
    ranked = sorted(zip(y_score, y_true), key=lambda kv: kv[0], reverse=True)[:k]
    return round(sum(lbl for _s, lbl in ranked) / len(ranked), 4)


def evaluate_taint_on_graph(
    edges: Iterable[Edge | tuple[str, str, float]],
    seed_bad: Mapping[str, float],
    ground_truth_bad: set[str],
    eval_nodes: Iterable[str],
    exchange_wallets: Iterable[str] = (),
    max_hops: int = 4,
    hop_decay: float = 0.5,
) -> dict[str, Any]:
    """Đánh giá `taint.py` so với baseline `1-hop_neighbor` trên tập nút kiểm thử `eval_nodes`."""
    edge_list = list(edges)
    risk_rows = compute_wallet_risk(
        edges=edge_list,
        seeds=seed_bad,
        exchange_wallets=exchange_wallets,
        max_hops=max_hops,
        hop_decay=hop_decay,
        lowercase=False,
    )
    risk_by_node = {str(r["address"]): r for r in risk_rows}

    one_hop_neighbors: set[str] = set()
    seed_keys = set(seed_bad.keys())
    for raw_e in edge_list:
        s = raw_e.src if isinstance(raw_e, Edge) else str(raw_e[0])
        d = raw_e.dst if isinstance(raw_e, Edge) else str(raw_e[1])
        if s in seed_keys:
            one_hop_neighbors.add(d)

    eval_list = [n for n in eval_nodes if n not in seed_keys]
    y_true = [1 if n in ground_truth_bad else 0 for n in eval_list]
    taint_scores = [float(risk_by_node.get(n, {}).get("risk_score", 0.0)) for n in eval_list]
    baseline_scores = [1.0 if n in one_hop_neighbors else 0.0 for n in eval_list]

    taint_roc, taint_pr = _compute_auc_metrics(y_true, taint_scores)
    base_roc, base_pr = _compute_auc_metrics(y_true, baseline_scores)

    return {
        "evaluated_at": now_iso(),
        "eval_nodes": len(eval_list),
        "positive_nodes": sum(y_true),
        "taint_multihop": {
            "roc_auc": taint_roc,
            "pr_auc": taint_pr,
            "precision_at_10": _precision_at_k(y_true, taint_scores, 10),
            "precision_at_25": _precision_at_k(y_true, taint_scores, 25),
        },
        "baseline_1hop": {
            "roc_auc": base_roc,
            "pr_auc": base_pr,
            "precision_at_10": _precision_at_k(y_true, baseline_scores, 10),
            "precision_at_25": _precision_at_k(y_true, baseline_scores, 25),
        },
        "beats_baseline_roc_auc": taint_roc > base_roc,
        "beats_baseline_pr_auc": taint_pr > base_pr,
    }


def generate_demo_aml_graph(seed: int = 42) -> tuple[list[Edge], dict[str, float], set[str], list[str], list[str]]:
    """Tạo đồ thị AML mô phỏng gồm chuỗi peel chain 2-3 hop, mixer fan-in/fan-out và ví sạch."""
    rng = random.Random(seed)
    edges: list[Edge] = []
    seed_bad: dict[str, float] = {}
    ground_truth_bad: set[str] = set()
    eval_nodes: list[str] = []
    exchanges = ["ex_binance", "ex_coinbase"]

    # 15 cụm rửa tiền (mỗi cụm: seed -> hop1 -> hop2 -> hop3 -> exchange)
    for i in range(15):
        s_node = f"bad_seed_{i}"
        h1 = f"launder_h1_{i}"
        h2 = f"launder_h2_{i}"
        h3 = f"launder_h3_{i}"
        seed_bad[s_node] = 1.0
        ground_truth_bad.update([h1, h2, h3])
        eval_nodes.extend([h1, h2, h3])
        edges.append(Edge(s_node, h1, rng.uniform(20_000, 80_000), tx_count=2, first_ts=1000, last_ts=1200))
        edges.append(Edge(h1, h2, rng.uniform(15_000, 75_000), tx_count=2, first_ts=1300, last_ts=1500))
        edges.append(Edge(h2, h3, rng.uniform(10_000, 70_000), tx_count=1, first_ts=1600, last_ts=1800))
        edges.append(Edge(h3, exchanges[i % 2], rng.uniform(9_000, 65_000), tx_count=1, first_ts=1900, last_ts=2000))
        # Thêm dòng tiền sạch nhỏ chảy vào h2 để kiểm tra suy giảm theo tỷ trọng USD.
        decoy = f"clean_src_{i}"
        eval_nodes.append(decoy)
        edges.append(Edge(decoy, h2, rng.uniform(500, 2_000), tx_count=1, first_ts=900, last_ts=1000))

    # 120 ví hoàn toàn bình thường giao dịch qua lại và nạp sàn.
    clean_nodes = [f"clean_w_{j}" for j in range(120)]
    eval_nodes.extend(clean_nodes)
    for j in range(120):
        u = clean_nodes[j]
        v = clean_nodes[(j + rng.randint(1, 15)) % 120]
        if u != v:
            edges.append(Edge(u, v, rng.uniform(100, 5_000), tx_count=1, first_ts=500, last_ts=2500))
        if j % 4 == 0:
            edges.append(Edge(u, exchanges[j % 2], rng.uniform(200, 8_000), tx_count=1, first_ts=2000, last_ts=3000))

    return edges, seed_bad, ground_truth_bad, sorted(set(eval_nodes)), exchanges


def load_elliptic_directory(elliptic_dir: Path) -> tuple[list[Edge], dict[str, float], set[str], list[str]]:
    """Đọc `elliptic_txs_classes.csv` và `elliptic_txs_edgelist.csv` từ bộ Kaggle Elliptic."""
    classes_path = elliptic_dir / "elliptic_txs_classes.csv"
    edges_path = elliptic_dir / "elliptic_txs_edgelist.csv"
    if not classes_path.exists() or not edges_path.exists():
        raise FileNotFoundError(f"Thiếu file Elliptic CSV trong {elliptic_dir}")

    illicit_nodes: list[str] = []
    eval_nodes: list[str] = []
    with classes_path.open("r", encoding="utf-8") as fh:
        for row in csv.DictReader(fh):
            tx_id = str(row["txId"]).strip()
            cls = str(row["class"]).strip()
            if cls == "1":
                illicit_nodes.append(tx_id)
                eval_nodes.append(tx_id)
            elif cls == "2":
                eval_nodes.append(tx_id)

    # Dùng 30% nút illicit đầu làm hạt giống đã biết, 70% còn lại để đánh giá khả năng phát hiện qua nhiều bước.
    split_idx = max(1, int(len(illicit_nodes) * 0.3))
    seed_bad = {nid: 1.0 for nid in illicit_nodes[:split_idx]}
    ground_truth_bad = set(illicit_nodes[split_idx:])

    edges: list[Edge] = []
    with edges_path.open("r", encoding="utf-8") as fh:
        for row in csv.DictReader(fh):
            edges.append(Edge(src=str(row["txId1"]).strip(), dst=str(row["txId2"]).strip(), total_usd=1000.0))

    return edges, seed_bad, ground_truth_bad, eval_nodes


def render_elliptic_markdown(report: dict[str, Any]) -> str:
    t = report["taint_multihop"]
    b = report["baseline_1hop"]
    return "\n".join(
        [
            "# Báo cáo Kiểm chứng Đồ thị Dòng tiền (Elliptic Benchmark)",
            "",
            f"- Thời điểm chạy: `{report['evaluated_at']}`",
            f"- Chế độ dữ liệu: `{report.get('mode', 'demo')}`",
            f"- Số nút kiểm thử: **{report['eval_nodes']}** (nút bẩn mục tiêu: **{report['positive_nodes']}**)",
            "",
            "| Phương pháp | ROC-AUC | PR-AUC | Precision@10 | Precision@25 |",
            "|---|---:|---:|---:|---:|",
            f"| **Taint Multi-hop + PageRank (CryptoGuard)** | **{t['roc_auc']:.4f}** | **{t['pr_auc']:.4f}** | **{t['precision_at_10']:.4f}** | **{t['precision_at_25']:.4f}** |",
            f"| Baseline 1-hop Neighbor | {b['roc_auc']:.4f} | {b['pr_auc']:.4f} | {b['precision_at_10']:.4f} | {b['precision_at_25']:.4f} |",
            "",
            f"- Vượt baseline ROC-AUC: **{'Có' if report['beats_baseline_roc_auc'] else 'Không'}**",
            f"- Vượt baseline PR-AUC: **{'Có' if report['beats_baseline_pr_auc'] else 'Không'}**",
            "",
        ]
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Kiểm chứng thuật toán graph taint trên Elliptic hoặc đồ thị demo.")
    parser.add_argument("--elliptic-dir", default=None, help="Đường dẫn thư mục chứa CSV Elliptic Kaggle")
    parser.add_argument("--demo", action="store_true", help="Chạy kiểm chứng trên đồ thị AML giả lập offline")
    parser.add_argument("--output-dir", default=str(REPORTS_DIR), help="Thư mục lưu báo cáo JSON/MD")
    args = parser.parse_args(argv)

    setup_logging("elliptic-validate")
    if args.elliptic_dir:
        edges, seeds, gt_bad, eval_nodes = load_elliptic_directory(Path(args.elliptic_dir))
        exchanges: list[str] = []
        mode = "elliptic_csv"
    else:
        edges, seeds, gt_bad, eval_nodes, exchanges = generate_demo_aml_graph()
        mode = "demo_aml_graph"

    report = evaluate_taint_on_graph(
        edges=edges,
        seed_bad=seeds,
        ground_truth_bad=gt_bad,
        eval_nodes=eval_nodes,
        exchange_wallets=exchanges,
    )
    report["mode"] = mode

    out_dir = Path(args.output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / "elliptic_validation.json").write_text(
        json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8"
    )
    (out_dir / "elliptic_validation.md").write_text(
        render_elliptic_markdown(report), encoding="utf-8"
    )
    log.info(
        "Elliptic validation (%s): Taint ROC-AUC=%.4f vs Baseline=%.4f",
        mode,
        report["taint_multihop"]["roc_auc"],
        report["baseline_1hop"]["roc_auc"],
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
