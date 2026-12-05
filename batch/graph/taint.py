"""
FILE: batch/graph/taint.py
THUỘC PHẦN: Người 4 – Batch, Lakehouse & Graph (Mục 5.3 – Điểm rủi ro ví)

NÓ LÀM GÌ:
    Cài đặt phần lõi thuật toán truy vết dòng tiền bẩn (Taint Propagation), tính
    PageRank và các chỉ số cấu trúc mạng lưới (`fan_in`, `fan_out`) bằng Python
    thuần trên đồ thị các ví tiền mã hóa.

    Hãy tưởng tượng mỗi ví tội phạm (như hacker trong danh sách OFAC) là một thùng
    "mực đỏ" có độ đậm đặc `1.0` (100% bẩn):
      - Khi ví bẩn A chuyển 300 USD sang ví B, trong khi ví B nhận tổng cộng 1.000 USD
        từ mọi người, thì tỷ lệ tiền bẩn chảy vào B là `300 / 1000 = 0.3` (30%).
      - Qua mỗi bước chuyển (hop), vết mực nhạt bớt một nửa (`hop_decay = 0.5`).
        Vậy độ bẩn của B là: `1.0 * 0.3 * 0.5 = 0.15`.
      - Thuật toán lan tối đa `k = 4` bước chuyển và luôn giữ lại con đường có vết
        mực đậm nhất (`best path`), ví bẩn gốc gần nhất (`nearest_bad`) và số bước (`hops`).
      - Đặc biệt: nếu dòng tiền chảy vào một **ví nóng của sàn** (ví dụ Binance 14),
        ví sàn giống như "bể nước khổng lồ của cả thành phố" — thuật toán DỪNG LẠI
        tại đó, không làm vấy bẩn hàng triệu người dùng rút tiền hợp pháp từ sàn!

VÌ SAO CẦN:
    - Trả lời câu hỏi KYT (Know Your Transaction) của bộ phận chống rửa tiền:
      "Ví vừa nạp tiền lên sàn có nằm cách ví hacker OFAC 2–3 bước không, đi qua
      những ví trung gian nào?".
    - Tách riêng thành Python thuần giúp `pytest` kiểm tra chặt chẽ từng trường hợp
      biên (ví OFAC luôn đạt 1.0, dừng ở ví sàn, suy giảm theo hop & tỷ lệ USD,
      vòng lặp chuyển tiền A -> B -> A) mà không cần bật cụm Spark.

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào:
        * `edges`: danh sách cạnh `(src, dst, total_usd)`
        * `seeds`: từ điển `{address: {"confidence": 1.0, "sources": ["ofac"]}}`
          hoặc `{address: 1.0}`
        * `exchange_wallets`: tập hợp địa chỉ ví sàn `{address, ...}`
    - Đầu ra: Danh sách bản ghi khớp bảng `lake.gold.wallet_risk` và khóa Redis
      `wallet_risk:{address}`.

CÁCH CHẠY:
    Được gọi bởi `batch/tests/test_taint.py`, `batch/spark/jobs/elliptic_validate.py`
    và đối chiếu với phiên bản phân tán trong `batch/spark/jobs/gold_wallet_risk.py`.

THUẬT NGỮ:
    - Taint (vết bẩn): điểm số `[0, 1]` đo mức độ tiền có nguồn gốc từ ví bị trừng phạt
      hoặc lừa đảo.
    - Hop (bước nhảy): một giao dịch chuyển token trực tiếp từ ví này sang ví kế tiếp.
    - PageRank: thuật toán nổi tiếng của Google đo "tầm quan trọng" của một đỉnh dựa
      trên số lượng và trọng lượng các đỉnh khác trỏ tới nó; trên blockchain, nó giúp
      nhận diện các ví trung tâm gom tiền.
    - Fan-in / Fan-out: số lượng ví khác nhau gửi tiền vào (`fan_in`) và nhận tiền ra
      (`fan_out`) từ một ví. Ví trung gian rửa tiền thường gom từ rất nhiều ví nhỏ
      (`fan_in` cao) hoặc chia nhỏ ra hàng chục ví mới (`fan_out` cao — peel chain).
"""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, field
import json
import math
from typing import Any, Iterable, Mapping

from common.timeutils import now_iso


@dataclass(frozen=True)
class Edge:
    """Một cạnh có hướng tổng hợp giữa 2 ví với tổng giá trị quy đổi USD."""

    src: str
    dst: str
    total_usd: float
    tx_count: int = 1
    first_ts: int | None = None
    last_ts: int | None = None


@dataclass
class TaintState:
    """Trạng thái vết bẩn tốt nhất tìm được cho một địa chỉ ví."""

    address: str
    taint_score: float = 0.0
    hops_to_bad: int | None = None
    nearest_bad: str | None = None
    path: list[str] = field(default_factory=list)
    sources: list[str] = field(default_factory=list)


def _normalize_seeds(
    seeds: Mapping[str, float | Mapping[str, Any]],
    lowercase: bool = True,
) -> dict[str, tuple[float, list[str]]]:
    """Chuẩn hóa đầu vào `seeds` về dạng `{addr: (confidence, [sources])}`."""
    norm: dict[str, tuple[float, list[str]]] = {}
    for raw_addr, val in seeds.items():
        addr = raw_addr.strip().lower() if lowercase else raw_addr.strip()
        if not addr:
            continue
        if isinstance(val, Mapping):
            conf = float(val.get("confidence", 1.0))
            raw_srcs = val.get("sources") or ([val["source"]] if val.get("source") else ["seed"])
            srcs = sorted({str(s) for s in raw_srcs if s})
        else:
            conf = float(val)
            srcs = ["seed"]
        conf = max(0.0, min(1.0, conf))
        if addr in norm:
            prev_conf, prev_srcs = norm[addr]
            norm[addr] = (max(prev_conf, conf), sorted(set(prev_srcs) | set(srcs)))
        else:
            norm[addr] = (conf, srcs)
    return norm


def _is_better_candidate(
    new_score: float,
    new_hops: int,
    new_bad: str,
    new_path: list[str],
    cur: TaintState | None,
    eps: float = 1e-12,
) -> bool:
    """Quy tắc chọn đường đi tốt nhất (hoàn toàn tất định để Spark và Python khớp nhau):
    1. Điểm `taint_score` cao hơn rõ rệt -> thắng.
    2. Nếu điểm bằng nhau -> số bước `hops` ngắn hơn thắng.
    3. Nếu vẫn bằng nhau -> thứ tự từ điển của `nearest_bad` rồi `path` nhỏ hơn thắng.
    """
    if cur is None or cur.hops_to_bad is None:
        return True
    if new_score > cur.taint_score + eps:
        return True
    if abs(new_score - cur.taint_score) <= eps:
        if new_hops < cur.hops_to_bad:
            return True
        if new_hops == cur.hops_to_bad:
            cur_bad = cur.nearest_bad or ""
            if (new_bad, new_path) < (cur_bad, cur.path):
                return True
    return False


def propagate_taint(
    edges: Iterable[Edge | tuple[str, str, float] | dict[str, Any]],
    seeds: Mapping[str, float | Mapping[str, Any]],
    exchange_wallets: Iterable[str] = (),
    max_hops: int = 4,
    hop_decay: float = 0.5,
    lowercase: bool = True,
) -> dict[str, TaintState]:
    """Lan truyền vết bẩn tối đa `max_hops` bước từ tập `seeds`.

    Công thức tại mỗi bước `u -> v` (brief mục 5.3):
        `usd_share(u, v) = total_usd(u, v) / sum_{x -> v} total_usd(x, v)`
        `candidate_taint(v) = taint(u) * usd_share(u, v) * hop_decay`

    Quy tắc dừng tại ví sàn:
        Nếu một ví thuộc `exchange_wallets` (và bản thân nó KHÔNG nằm trong danh sách
        trừng phạt `seeds`), nó được coi là bể gom tiền của sàn tập trung: không bị
        gán điểm tội phạm và tuyệt đối không truyền vết bẩn sang các ví rút tiền phía sau.
    """
    seed_map = _normalize_seeds(seeds, lowercase=lowercase)
    exch_set = {w.strip().lower() if lowercase else w.strip() for w in exchange_wallets if w and w.strip()}

    # Gộp các cạnh trùng `(src, dst)` nếu dữ liệu đầu vào chưa gộp sẵn.
    pair_usd: dict[tuple[str, str], float] = defaultdict(float)
    all_nodes: set[str] = set(seed_map.keys()) | set(exch_set)

    for raw_e in edges:
        if isinstance(raw_e, Edge):
            s, d, usd = raw_e.src, raw_e.dst, float(raw_e.total_usd)
        elif isinstance(raw_e, Mapping):
            s = str(raw_e["src"])
            d = str(raw_e["dst"])
            usd = float(raw_e.get("total_usd", 0.0))
        else:
            s, d, usd = str(raw_e[0]), str(raw_e[1]), float(raw_e[2])

        if lowercase:
            s, d = s.strip().lower(), d.strip().lower()
        else:
            s, d = s.strip(), d.strip()

        if not s or not d or s == d or usd <= 0.0:
            continue
        pair_usd[(s, d)] += usd
        all_nodes.add(s)
        all_nodes.add(d)

    total_in_usd: dict[str, float] = defaultdict(float)
    outgoing: dict[str, list[tuple[str, float]]] = defaultdict(list)
    for (s, d), usd in pair_usd.items():
        total_in_usd[d] += usd
        outgoing[s].append((d, usd))

    best: dict[str, TaintState] = {addr: TaintState(address=addr) for addr in all_nodes}
    frontier: dict[str, TaintState] = {}

    for addr, (conf, srcs) in seed_map.items():
        if conf <= 0.0:
            continue
        st = TaintState(
            address=addr,
            taint_score=conf,
            hops_to_bad=0,
            nearest_bad=addr,
            path=[addr],
            sources=srcs,
        )
        best[addr] = st
        frontier[addr] = st

    for _hop in range(1, max_hops + 1):
        if not frontier:
            break
        next_frontier: dict[str, TaintState] = {}

        for u_addr, u_state in frontier.items():
            # Nếu u là ví sàn (và không phải ví bị trừng phạt trực tiếp), không lan tiếp.
            if u_addr in exch_set and u_addr not in seed_map:
                continue

            for v_addr, edge_usd in outgoing.get(u_addr, ()):
                # Không đi vòng lại đỉnh đã nằm trên đường đi hiện tại (tránh chu trình).
                if v_addr in u_state.path:
                    continue
                # Dừng ngay khi gặp ví sàn hợp pháp: không biến ví sàn thành nghi phạm rửa tiền
                # và không truyền tiếp qua người rút tiền từ sàn.
                if v_addr in exch_set and v_addr not in seed_map:
                    continue

                denom = total_in_usd.get(v_addr, 0.0)
                if denom <= 0.0:
                    continue

                usd_share = edge_usd / denom
                cand_score = u_state.taint_score * usd_share * hop_decay
                if cand_score <= 0.0:
                    continue

                cand_hops = (u_state.hops_to_bad or 0) + 1
                cand_bad = u_state.nearest_bad or u_addr
                cand_path = [*u_state.path, v_addr]

                if _is_better_candidate(cand_score, cand_hops, cand_bad, cand_path, best.get(v_addr)):
                    new_state = TaintState(
                        address=v_addr,
                        taint_score=cand_score,
                        hops_to_bad=cand_hops,
                        nearest_bad=cand_bad,
                        path=cand_path,
                        sources=list(u_state.sources),
                    )
                    best[v_addr] = new_state
                    next_frontier[v_addr] = new_state

        frontier = next_frontier

    return best


def compute_pagerank(
    nodes: Iterable[str],
    edges: Iterable[tuple[str, str, float]],
    damping: float = 0.85,
    max_iter: int = 20,
    tol: float = 1e-6,
) -> dict[str, float]:
    """Tính điểm PageRank lặp đơn giản trên đồ thị ví (cũng dùng làm fallback khi thiếu GraphFrames).

    - Tổng điểm PageRank chuẩn hóa sao cho trung bình mỗi đỉnh xấp xỉ `1.0 / N` (hoặc tổng = 1.0).
    - Hỗ trợ các đỉnh cụt (dangling nodes — ví chỉ nhận tiền chưa từng chuyển đi) bằng cách
      phân phối đều phần dư cho toàn mạng.
    """
    node_list = sorted(set(nodes))
    n = len(node_list)
    if n == 0:
        return {}

    out_neighbors: dict[str, list[str]] = defaultdict(list)
    for s, d, usd in edges:
        if s != d and usd > 0 and s in node_list and d in node_list:
            out_neighbors[s].append(d)

    # Khử cạnh trùng trong danh sách kề PageRank chuẩn.
    dedup_out = {u: sorted(set(vs)) for u, vs in out_neighbors.items()}

    init_val = 1.0 / n
    ranks: dict[str, float] = {u: init_val for u in node_list}
    base_teleport = (1.0 - damping) / n

    for _ in range(max_iter):
        dangling_sum = sum(ranks[u] for u in node_list if not dedup_out.get(u))
        dangling_share = damping * dangling_sum / n
        new_ranks = {u: base_teleport + dangling_share for u in node_list}

        for u, vs in dedup_out.items():
            deg = len(vs)
            if deg == 0:
                continue
            contrib = damping * ranks[u] / deg
            for v in vs:
                new_ranks[v] += contrib

        diff = sum(abs(new_ranks[u] - ranks[u]) for u in node_list)
        ranks = new_ranks
        if diff < tol:
            break

    return ranks


def combine_risk_score(
    taint_score: float,
    is_seed: bool,
    seed_confidence: float,
    is_exchange: bool,
    fan_in: int,
    fan_out: int,
    pagerank: float,
    max_pagerank: float,
) -> float:
    """Tính `risk_score` tổng hợp trong đoạn `[0.0, 1.0]`:
    - Ví nằm trực tiếp trong danh sách trừng phạt (`is_seed`): giữ nguyên mức tối đa
      của nguồn nhãn (ví dụ OFAC luôn đạt `1.0`).
    - Ví nóng hợp pháp của sàn (`is_exchange` và không phải seed): `0.0`.
    - Ví có vết bẩn lan truyền (`taint_score > 0`): kết hợp `taint_score` làm gốc,
      cộng điểm thưởng nhẹ nếu ví có hành vi trung chuyển đáng ngờ (vừa nhận nhiều nguồn
      vừa phát tán nhiều nơi + PageRank cao), giới hạn tối đa `0.99` để phân biệt với seed gốc `1.0`.
    - Ví hoàn toàn sạch (`taint_score == 0`): `0.0` (tránh đẩy nhầm hàng triệu ví thường lên Redis).
    """
    if is_seed:
        return round(max(0.0, min(1.0, seed_confidence)), 6)
    if is_exchange or taint_score <= 0.0:
        return 0.0

    hub_signal = min(1.0, math.log1p(min(fan_in, fan_out)) / math.log1p(20.0))
    pr_signal = min(1.0, (pagerank / max_pagerank) if max_pagerank > 0 else 0.0)
    multiplier = 1.0 + 0.12 * hub_signal + 0.03 * pr_signal
    return round(min(0.99, taint_score * multiplier), 6)


def _ts_to_ms(raw_ts: Any) -> int | None:
    if raw_ts is None:
        return None
    if isinstance(raw_ts, (int, float)):
        v = int(raw_ts)
        return v * 1000 if v < 10_000_000_000 else v
    try:
        from common.timeutils import parse_iso_to_ms

        return parse_iso_to_ms(str(raw_ts))
    except Exception:
        return None


def compute_wallet_risk(
    edges: Iterable[Edge | tuple[str, str, float] | dict[str, Any]],
    seeds: Mapping[str, float | Mapping[str, Any]],
    exchange_wallets: Iterable[str] = (),
    max_hops: int = 4,
    hop_decay: float = 0.5,
    computed_at: str | None = None,
    reference_ts_ms: int | None = None,
    lowercase: bool = True,
) -> list[dict[str, Any]]:
    """Hàm trọn gói tính bảng `wallet_risk` bằng Python thuần.

    Trả về danh sách dict có đầy đủ các cột của `lake.gold.wallet_risk` (hợp đồng mục 10)
    kèm trường `sources`, `wallet_age_hours`, `forwarding_velocity` và đồng bộ lên Redis.
    """
    ts = computed_at or now_iso()
    seed_map = _normalize_seeds(seeds, lowercase=lowercase)
    exch_set = {w.strip().lower() if lowercase else w.strip() for w in exchange_wallets if w and w.strip()}

    pair_usd: dict[tuple[str, str], float] = defaultdict(float)
    in_senders: dict[str, set[str]] = defaultdict(set)
    out_receivers: dict[str, set[str]] = defaultdict(set)
    in_usd_total: dict[str, float] = defaultdict(float)
    out_usd_total: dict[str, float] = defaultdict(float)
    first_seen_ms: dict[str, int] = {}
    last_seen_ms: dict[str, int] = {}
    max_edge_ts: int | None = None
    nodes: set[str] = set(seed_map.keys()) | set(exch_set)

    for raw_e in edges:
        e_first: int | None = None
        e_last: int | None = None
        if isinstance(raw_e, Edge):
            s, d, usd = raw_e.src, raw_e.dst, float(raw_e.total_usd)
            e_first = _ts_to_ms(raw_e.first_ts)
            e_last = _ts_to_ms(raw_e.last_ts)
        elif isinstance(raw_e, Mapping):
            s, d, usd = str(raw_e["src"]), str(raw_e["dst"]), float(raw_e.get("total_usd", 0.0))
            e_first = _ts_to_ms(raw_e.get("first_ts"))
            e_last = _ts_to_ms(raw_e.get("last_ts"))
        else:
            s, d, usd = str(raw_e[0]), str(raw_e[1]), float(raw_e[2])

        s = s.strip().lower() if lowercase else s.strip()
        d = d.strip().lower() if lowercase else d.strip()
        if not s or not d or s == d or usd <= 0.0:
            continue

        pair_usd[(s, d)] += usd
        in_senders[d].add(s)
        out_receivers[s].add(d)
        in_usd_total[d] += usd
        out_usd_total[s] += usd
        nodes.add(s)
        nodes.add(d)

        for t_val in (e_first, e_last):
            if t_val is not None:
                if max_edge_ts is None or t_val > max_edge_ts:
                    max_edge_ts = t_val
                for w in (s, d):
                    if w not in first_seen_ms or t_val < first_seen_ms[w]:
                        first_seen_ms[w] = t_val
                    if w not in last_seen_ms or t_val > last_seen_ms[w]:
                        last_seen_ms[w] = t_val

    ref_ms = reference_ts_ms if reference_ts_ms is not None else max_edge_ts
    compact_edges = [(s, d, usd) for (s, d), usd in pair_usd.items()]
    taint_states = propagate_taint(
        edges=compact_edges,
        seeds=seeds,
        exchange_wallets=exch_set,
        max_hops=max_hops,
        hop_decay=hop_decay,
        lowercase=lowercase,
    )
    pr_scores = compute_pagerank(nodes, compact_edges)
    max_pr = max(pr_scores.values(), default=0.0)

    rows: list[dict[str, Any]] = []
    for addr in sorted(nodes):
        st = taint_states.get(addr, TaintState(address=addr))
        is_seed = addr in seed_map
        seed_conf, seed_srcs = seed_map.get(addr, (0.0, []))
        is_exch = addr in exch_set and not is_seed
        f_in = len(in_senders.get(addr, ()))
        f_out = len(out_receivers.get(addr, ()))
        pr = pr_scores.get(addr, 0.0)

        w_first = first_seen_ms.get(addr)
        w_last = last_seen_ms.get(addr)
        if ref_ms is not None and w_first is not None:
            age_hours = round(max(0.0, (ref_ms - w_first) / 3_600_000.0), 4)
        else:
            age_hours = 0.0

        tot_in = in_usd_total.get(addr, 0.0)
        tot_out = out_usd_total.get(addr, 0.0)
        pass_through_ratio = (min(tot_in, tot_out) / max(tot_in, 1.0)) if tot_in > 0 else 0.0
        span_hours = (
            max(0.05, (w_last - w_first) / 3_600_000.0)
            if (w_first is not None and w_last is not None and w_last >= w_first)
            else 1.0
        )
        # Tốc độ luân chuyển (USD/giờ nhân với tỷ lệ nhận-xong-chuyển-ngay).
        fwd_velocity = round((min(tot_in, tot_out) / span_hours) * pass_through_ratio, 2)

        r_score = combine_risk_score(
            taint_score=st.taint_score,
            is_seed=is_seed,
            seed_confidence=seed_conf,
            is_exchange=is_exch,
            fan_in=f_in,
            fan_out=f_out,
            pagerank=pr,
            max_pagerank=max_pr,
        )

        rows.append(
            {
                "address": addr,
                "risk_score": r_score,
                "taint_score": round(st.taint_score, 6),
                "hops_to_bad": st.hops_to_bad,
                "nearest_bad": st.nearest_bad,
                "path": json.dumps(st.path),
                "pagerank": round(pr, 8),
                "fan_in": f_in,
                "fan_out": f_out,
                "wallet_age_hours": age_hours,
                "forwarding_velocity": fwd_velocity,
                "is_exchange": bool(addr in exch_set),
                "computed_at": ts,
                "sources": seed_srcs if is_seed else st.sources,
            }
        )

    return rows


def format_redis_wallet_risk_hash(row: Mapping[str, Any]) -> dict[str, str]:
    """Đổi 1 dòng `wallet_risk` sang đúng các trường Redis Hash `wallet_risk:{address}`
    theo `docs/data_contracts.md` mục 8:
        `score`, `hops`, `nearest_bad`, `path` (JSON list), `sources`, `updated_at`.
    """
    raw_path = row.get("path", "[]")
    path_json = raw_path if isinstance(raw_path, str) else json.dumps(list(raw_path))
    raw_sources = row.get("sources", [])
    sources_json = raw_sources if isinstance(raw_sources, str) else json.dumps(list(raw_sources))
    return {
        "score": f"{float(row['risk_score']):.6f}",
        "hops": "" if row.get("hops_to_bad") is None else str(int(row["hops_to_bad"])),
        "nearest_bad": str(row.get("nearest_bad") or ""),
        "path": path_json,
        "sources": sources_json,
        "updated_at": str(row.get("computed_at") or now_iso()),
    }


def extract_wallet_subgraph(
    edges: Iterable[Edge | tuple[str, str, float] | Mapping[str, Any]],
    wallet_risk_map: Mapping[str, Mapping[str, Any]],
    center_address: str,
    max_hops: int = 2,
    max_nodes: int = 40,
) -> dict[str, Any]:
    """Trích xuất đồ thị con (subgraph) quanh `center_address` để phục vụ Output O4."""
    center = center_address.strip().lower()
    adj: dict[str, list[tuple[str, str, float, int]]] = defaultdict(list)
    pair_agg: dict[tuple[str, str], tuple[float, int]] = {}

    for raw_e in edges:
        if isinstance(raw_e, Edge):
            s, d, usd, cnt = raw_e.src.lower(), raw_e.dst.lower(), float(raw_e.total_usd), int(raw_e.tx_count)
        elif isinstance(raw_e, Mapping):
            s = str(raw_e["src"]).strip().lower()
            d = str(raw_e["dst"]).strip().lower()
            usd = float(raw_e.get("total_usd", 0.0))
            cnt = int(raw_e.get("tx_count", 1))
        else:
            s, d, usd = str(raw_e[0]).strip().lower(), str(raw_e[1]).strip().lower(), float(raw_e[2])
            cnt = 1
        if not s or not d or s == d or usd <= 0.0:
            continue
        prev_u, prev_c = pair_agg.get((s, d), (0.0, 0))
        pair_agg[(s, d)] = (prev_u + usd, prev_c + cnt)

    for (s, d), (usd, cnt) in pair_agg.items():
        adj[s].append((s, d, usd, cnt))
        adj[d].append((s, d, usd, cnt))

    # Duyệt BFS ưu tiên các cạnh USD lớn nhất để giữ các mắt xích quan trọng.
    visited_hop: dict[str, int] = {center: 0}
    queue: list[str] = [center]
    while queue and len(visited_hop) < max_nodes:
        cur = queue.pop(0)
        cur_hop = visited_hop[cur]
        if cur_hop >= max_hops:
            continue
        neighbors = sorted(adj.get(cur, ()), key=lambda item: item[2], reverse=True)
        for s, d, _usd, _cnt in neighbors:
            other = d if s == cur else s
            if other not in visited_hop:
                visited_hop[other] = cur_hop + 1
                queue.append(other)
                if len(visited_hop) >= max_nodes:
                    break

    nodes_out: list[dict[str, Any]] = []
    for addr, hop in sorted(visited_hop.items(), key=lambda kv: (kv[1], kv[0])):
        info = wallet_risk_map.get(addr, {})
        score = float(info.get("risk_score", 0.0) or 0.0)
        is_exch = bool(info.get("is_exchange", False))
        hops_bad = info.get("hops_to_bad")
        if addr == center:
            role = "target"
        elif hops_bad == 0 or score >= 0.99:
            role = "bad_seed"
        elif is_exch:
            role = "exchange"
        elif score >= 0.3:
            role = "risky_hop"
        else:
            role = "neighbor"
        nodes_out.append(
            {
                "address": addr,
                "risk_score": round(score, 4),
                "role": role,
                "hop_from_center": hop,
                "is_exchange": is_exch,
                "hops_to_bad": hops_bad,
            }
        )

    sub_edges = [
        {"src": s, "dst": d, "total_usd": round(usd, 2), "tx_count": cnt}
        for (s, d), (usd, cnt) in sorted(pair_agg.items(), key=lambda kv: kv[1][0], reverse=True)
        if s in visited_hop and d in visited_hop
    ]
    related = [n["address"] for n in nodes_out if n["address"] != center]
    return {
        "center": center,
        "nodes": nodes_out,
        "edges": sub_edges,
        "related_wallets": related,
    }


def sync_wallet_risk_to_redis(
    risk_rows: Iterable[Mapping[str, Any]],
    edges: Iterable[Edge | tuple[str, str, float] | Mapping[str, Any]],
    redis_client: Any,
    min_risk_to_push: float = 0.01,
    ttl_seconds: int = 7 * 86400,
) -> int:
    """Đẩy các ví có rủi ro (hoặc là ví sàn) lên Redis `wallet_risk:{address}` và
    lưu subgraph lân cận `wallet_neighbors:{address}` cho O4.
    """
    rows_list = list(risk_rows)
    risk_map = {str(r["address"]).lower(): r for r in rows_list}
    edges_list = list(edges)
    pushed = 0

    for row in rows_list:
        addr = str(row["address"]).lower()
        score = float(row.get("risk_score", 0.0) or 0.0)
        if score < min_risk_to_push and not row.get("is_exchange"):
            continue
        h_key = f"wallet_risk:{addr}"
        redis_client.hset(h_key, mapping=format_redis_wallet_risk_hash(row))
        if ttl_seconds > 0:
            redis_client.expire(h_key, ttl_seconds)
        if score >= min_risk_to_push:
            subgraph = extract_wallet_subgraph(edges_list, risk_map, addr, max_hops=2, max_nodes=30)
            n_key = f"wallet_neighbors:{addr}"
            redis_client.set(n_key, json.dumps(subgraph, ensure_ascii=False), ex=ttl_seconds)
        pushed += 1
    return pushed
