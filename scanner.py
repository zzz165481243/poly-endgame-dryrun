#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Polymarket 铁规则尾盘扫货监控 + 0资金模拟盘 (Endgame Dry-Run Scanner)
==================================================================
专为小资金（默认 1,000 人民币 ≈ $140 USDC）设计的 0 本金试跑验证工具：
1. 实时拉取 Polymarket Gamma API 活跃盘口，自动剔除：
   - 存在 UMA 争议历史（disputed）的高危雷区
   - 仍在进行中的体育直播盘（live=True 且 ended!=True）
   - 政治/战争/言论/模糊主观条款（DANGER_TRAP）
2. 强制拉取 CLOB 真实卖盘订单簿（绝不轻信 Gamma 中间价），按真实挂单深度计算：
   - 1,000 RMB (~$140) 吃单 VWAP 均价 & 可成交深度
   - 按官方 feeSchedule 动态费率扣除 Taker 手续费（同时给出 Maker 0 费收益）
   - 保守锁仓周期（至少按 24h UMA 结算期计算）折算真实年化 APR
3. 内置 SQLite 0资金模拟盘（paper_trades.db）：
   - --record  自动将过审的「铁规则尾盘」记入模拟盘
   - --settle  自动回查已结算结果，统计真实胜率、实际收益率与回撤
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sqlite3
import statistics
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import parse_qs, urlparse

import requests

from verifiers import VerifyResult, verify_outcome

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")

GAMMA_API = "https://gamma-api.polymarket.com"
CLOB_API = "https://clob.polymarket.com"
USD_TO_CNY = 7.25

# 仓位与相关性风控上限常量
MAX_TOTAL_EXPOSURE_PCT = 0.70
MAX_SAME_SOURCE_POSITIONS = 1
DEFAULT_COST_PER_ROUNDTRIP_PCT = float(os.environ.get("COST_PER_ROUNDTRIP", "0.5"))
RESIDUAL_RISK_PCT = float(os.environ.get("RESIDUAL_RISK_PCT", "0.003"))

DB_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "paper_trades.db")
SCAN_LOGS_JSONL = os.path.join(os.path.dirname(os.path.abspath(__file__)), "scan_logs.jsonl")

# 铁规则客观数据源白名单域名/关键词
SAFE_SOURCE_DOMAINS = (
    "nfl.com", "nba.com", "nhl.com", "mlb.com", "ncaa.com", "espn.com",
    "fifa.com", "uefa.com", "premierleague.com", "laliga.com", "bundesliga.com",
    "seriea.it", "ligue1.com", "flashscore", "sofascore", "Transfermarkt",
    "atptour.com", "wtatennis.com", "ufc.com", "pgatour.com", "formula1.com",
    "hltv.org", "vlr.gg", "liquipedia.net", "lolesports.com", "opticodds",
    "binance.com", "coinbase.com", "chain.link", "pyth.network", "coingecko.com",
    "nasdaq.com", "nyse.com", "finance.yahoo.com", "tradingview.com",
    "bls.gov", "federalreserve.gov", "cmegroup.com", "treasury.gov",
    "weather.gov", "noaa.gov", "wunderground.com", "accuweather.com",
)

# 高危主观/政治/文字游戏黑名单关键词
DANGER_KEYWORDS = (
    "invade", "invasion", "ceasefire", "war ", "strike ", "airstrike", "nuclear",
    "resign", "impeach", "indict", "arrest", "pardon", "assassinate",
    "trump", "biden", "putin", "zelensky", "xi jinping", "netanyahu", "khamenei",
    "president", "election", "nomination", "senate", "congress", "parliament",
    "prime minister", "governor", "supreme court", "tariff", "sanction",
    "aliens", "ufo", "satoshi", "tweet", "post on x", "truth social",
    "say ", "mention ", "announce", "confirm that", "de facto", "regime",
    "coup", "martial law", "default on debt", "bankruptcy", "delist",
)

AMBIGUOUS_RULE_WORDS = (
    "consensus of credible", "credible reporting", "sole discretion",
    "widely reported", "major news outlets", "ambiguity",
)

# 兜底/平局/延期/事后修正条款降级词（命中即降为 CAUTION_VERIFY 且禁止 POST_END_DATE）
FALLBACK_CAUTION_WORDS = (
    "50-50", "50 50", "resolve 0.5", "no result", "abandoned",
    "canceled", "postponed", "was clearly erroneous",
    "successor index", "within seven (7)",
)

OBJECTIVE_FEE_TYPES = {
    "sports_fees_v3", "crypto_fees_v2", "crypto_btc_5m_15m_fees",
    "finance_prices_fees", "weather_fees", "economics_fees",
}

DANGER_FEE_TYPES = {
    "politics_fees", "politics_elections_fees",
}


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def parse_iso(ts: Optional[str]) -> Optional[datetime]:
    if not ts:
        return None
    try:
        return datetime.fromisoformat(ts.replace("Z", "+00:00"))
    except Exception:
        return None


def safe_json_loads(raw: Any, default: Any) -> Any:
    if raw is None:
        return default
    if isinstance(raw, (list, dict)):
        return raw
    try:
        return json.loads(raw)
    except Exception:
        return default


def init_db(db_path: Optional[str] = None, readonly: bool = False) -> sqlite3.Connection:
    db_path = db_path or DB_PATH
    if readonly and os.path.exists(db_path):
        uri = f"file:{db_path}?mode=ro"
        return sqlite3.connect(uri, uri=True)
    conn = sqlite3.connect(db_path)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS paper_trades (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            created_at TEXT NOT NULL,
            market_id TEXT NOT NULL,
            condition_id TEXT,
            token_id TEXT NOT NULL,
            slug TEXT,
            question TEXT NOT NULL,
            outcome TEXT NOT NULL,
            safety_tier TEXT NOT NULL,
            stage TEXT NOT NULL,
            resolution_source TEXT,
            end_date TEXT,
            budget_usd REAL NOT NULL,
            fill_usd REAL NOT NULL,
            shares REAL NOT NULL,
            best_ask REAL NOT NULL,
            vwap_ask REAL NOT NULL,
            fee_rate REAL NOT NULL,
            taker_fee_usd REAL NOT NULL,
            expected_net_usd REAL NOT NULL,
            est_lockup_hours REAL NOT NULL,
            est_apr_pct REAL NOT NULL,
            status TEXT NOT NULL DEFAULT 'OPEN',
            settled_at TEXT,
            settled_price REAL,
            realized_net_usd REAL,
            notes TEXT,
            UNIQUE(market_id, token_id)
        )
    """)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS scan_logs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            scanned_at TEXT NOT NULL,
            markets_scanned INTEGER NOT NULL,
            raw_candidates INTEGER NOT NULL,
            safe_passed INTEGER NOT NULL,
            best_apr_pct REAL,
            best_ev_per_day REAL,
            notes TEXT
        )
    """)
    conn.commit()
    return conn


def append_scan_log_jsonl(entry: Dict[str, Any], path: Optional[str] = None) -> None:
    """
    将每轮扫描记录追加写入独立文件 scan_logs.jsonl（不写入 paper_trades.db，避免污染数据库与 CI 产生空提交）。
    """
    target = path or SCAN_LOGS_JSONL
    with open(target, "a", encoding="utf-8") as f:
        f.write(json.dumps(entry, ensure_ascii=False) + "\n")


def count_jsonl_scan_logs(path: Optional[str] = None) -> int:
    target = path or SCAN_LOGS_JSONL
    if not os.path.exists(target):
        return 0
    cnt = 0
    with open(target, "r", encoding="utf-8", errors="replace") as f:
        for line in f:
            if line.strip():
                cnt += 1
    return cnt


def ensure_paper_trades_verify_columns(conn: sqlite3.Connection) -> None:
    """
    懒迁移 paper_trades 独立验证字段（仅在实际写入新记录时调用，绝不改动历史记录）。
    """
    cols = {row[1] for row in conn.execute("PRAGMA table_info(paper_trades)").fetchall()}
    for col_name in ("verify_status", "verify_source", "verify_evidence", "verified_at"):
        if col_name not in cols:
            conn.execute(f"ALTER TABLE paper_trades ADD COLUMN {col_name} TEXT")


def count_verified_rows(rows: List[sqlite3.Row]) -> Tuple[int, int]:
    """
    统计给定记录中有 verify_status == 'VERIFIED' 的笔数与总笔数（兼容未迁移的历史库）。
    """
    total = len(rows)
    verified = 0
    for r in rows:
        keys = r.keys() if hasattr(r, "keys") else ()
        if "verify_status" in keys and r["verify_status"] == "VERIFIED":
            verified += 1
    return verified, total


def extract_resolution_source(market: dict, event: dict) -> str:
    """
    提取盘口官方结算源：
    1. 优先用 market.resolutionSource / event.resolutionSource；
    2. 为空时从 description 中抽取第一个 URL；
    3. 仍抽不到时用 market:<id> 单独成键（绝不退化为共用键 "(见描述)"）。
    """
    raw = str(market.get("resolutionSource") or event.get("resolutionSource") or "").strip()
    if raw and raw != "(见描述)":
        return raw
    desc = str(market.get("description") or event.get("description") or "")
    m_url = re.search(r"https?://[^\s)\]'\"<>]+", desc)
    if m_url:
        return m_url.group(0).rstrip(".,;:")
    mid = str(market.get("id") or "")
    return f"market:{mid}" if mid else "market:unknown"


def get_source_keys(
    resolution_source: Optional[str],
    slug: Optional[str],
    market_id: Optional[str] = None,
) -> Tuple[str, str]:
    """
    提取同源相关性主键：(resolution_source 的 netloc+path[+稳定站点参数], slug 去数字前缀)。
    - 例如 portwatch.imf.org/pages/cb585622...（霍尔木兹）与 44d73fd0...（巴拿马）不同键；
    - 例如 aviationweather.gov/api/data/metar?ids=kord 与 ids=eglc / ids=ksfo 按站点区分，3 城市分开；
    - 无有效数据源或历史占位 "(见描述)" 时退化为 market:<id> 单独成键，避免多盘误共用同一键。
    """
    src = (resolution_source or "").strip().lower()
    if not src or src == "(见描述)":
        src_key = f"market:{market_id}" if market_id else ""
    elif src.startswith("http"):
        u = urlparse(src)
        base = u.netloc.lower() + u.path.lower().rstrip("/")
        qs = parse_qs(u.query)
        stable_parts = []
        for k in ("ids", "station", "symbol", "series", "id"):
            if k in qs and qs[k]:
                stable_parts.append(f"{k}={qs[k][0].lower()}")
        src_key = f"{base}?{'&'.join(stable_parts)}" if stable_parts else base
    else:
        src_key = src
    slug_prefix = re.sub(r"\d+", "", (slug or "").strip().lower()).strip("-")
    return src_key, slug_prefix


def get_settled_lockup_stats(rows: List[sqlite3.Row], stage: Optional[str] = None) -> Optional[Dict[str, float]]:
    """
    从已结算记录中计算真实锁仓小时数统计 (min / median / max)。
    """
    hours: List[float] = []
    for r in rows:
        if stage is not None and r["stage"] != stage:
            continue
        t0 = parse_iso(r["created_at"])
        t1 = parse_iso(r["settled_at"])
        if t0 and t1 and t1 >= t0:
            hours.append((t1 - t0).total_seconds() / 3600.0)
    if not hours:
        return None
    return {
        "count": float(len(hours)),
        "min": min(hours),
        "median": statistics.median(hours),
        "max": max(hours),
    }


def get_stage_median_lockup_hours(conn: sqlite3.Connection, stage: str) -> float:
    """
    获取同一 stage 的历史真实锁仓中位数（settled_at - created_at），
    无同 stage 历史则退化为全库已结算中位数，全库无历史时退化为 12.0h（绝不使用 24h 常数）。
    """
    conn.row_factory = sqlite3.Row
    rows = conn.execute(
        "SELECT stage, created_at, settled_at FROM paper_trades WHERE settled_at IS NOT NULL AND created_at IS NOT NULL"
    ).fetchall()
    st = get_settled_lockup_stats(rows, stage=stage)
    if st is None:
        st = get_settled_lockup_stats(rows, stage=None)
    return st["median"] if st is not None else 12.0


def calc_market_expected_net_usd(row: Any) -> float:
    """
    计算/提取单笔 OPEN 记录的市场概率口径预期净收益：
    - 若库中 expected_net_usd 已按市场中间价写入（<= 0），直接使用；
    - 若为旧版按 100% 全赢写入的正值，按 shares * mid - fill_usd - taker_fee_usd 重算，
      其中 mid = (best_bid + best_ask) / 2（若 best_bid 缺失或 <= 0 则退化为 best_ask）。
    """
    exp_val = float(row["expected_net_usd"] or 0.0)
    if exp_val <= 0.0:
        return exp_val
    best_ask = float(row["best_ask"])
    row_keys = row.keys() if hasattr(row, "keys") else ()
    best_bid = float(row["best_bid"]) if ("best_bid" in row_keys and row["best_bid"] is not None) else 0.0
    mid = (best_bid + best_ask) / 2.0 if best_bid > 0.0 else best_ask
    return float(row["shares"]) * mid - float(row["fill_usd"]) - float(row["taker_fee_usd"])


def calc_polymarket_fee_per_share(price: float, fee_schedule: Optional[dict], fees_enabled: bool) -> Tuple[float, float]:
    """
    依据 Polymarket feeSchedule 计算每股 Taker 手续费:
      fee_per_share = rate * (p * (1 - p)) ** exponent
    若 fees_enabled=False 或 rate=0，返回 (0.0, 0.0)。
    返回: (fee_per_share_usd, rate)
    """
    if not fees_enabled or not fee_schedule or not isinstance(fee_schedule, dict):
        return 0.0, 0.0
    rate = float(fee_schedule.get("rate") or 0.0)
    exponent = float(fee_schedule.get("exponent") or 1.0)
    if rate <= 0 or price <= 0 or price >= 1:
        return 0.0, rate
    fee = rate * ((price * (1.0 - price)) ** exponent)
    return fee, rate


def classify_safety(market: dict, event: dict, stage: Optional[str] = None) -> Tuple[str, List[str]]:
    """
    铁规则安全评级：
      - DANGER_TRAP: 存在 UMA 争议、政治/战争/言论、模糊主观条款
      - CAUTION_VERIFY: 命中规则兜底/平局/修正条款（50-50 / successor index 等）或 UMA 未终审，需人工逐字复核
        * 例外：若 stage == 'ENDED_WAITING_SETTLE'（或已官方终场/已结算体育盘），赛事已完赛，兜底取消/平局条款不再适用
      - SAFE_OBJECTIVE: 明确客观数据源（体育官方比分、交易所喂价、气象、官方宏观数据）且无模糊/兜底降级词
    """
    reasons: List[str] = []
    uma_list = [str(s).lower() for s in safe_json_loads(market.get("umaResolutionStatuses"), [])]
    if any(s == "disputed" for s in uma_list):
        return "DANGER_TRAP", ["历史存在 UMA 争议(disputed)"]

    uma_status = str(market.get("umaResolutionStatus") or market.get("resolutionStatus") or "").lower()
    has_uma_proposed = ("proposed" in uma_list) and (uma_status != "resolved")

    fee_type = str(market.get("feeType") or "").lower()
    if fee_type in DANGER_FEE_TYPES:
        return "DANGER_TRAP", [f"高危分类({fee_type})"]

    q = (market.get("question") or "").lower()
    desc = (market.get("description") or event.get("description") or "").lower()
    res_src = (market.get("resolutionSource") or event.get("resolutionSource") or "").lower()

    for kw in DANGER_KEYWORDS:
        if kw in q:
            return "DANGER_TRAP", [f"标题含高危政治/主观词({kw.strip()})"]

    # 判断是否已确认终场（ENDED_WAITING_SETTLE 时体育/电竞/网球模板兜底词与主观裁定词不再误杀）
    ev_ended = event.get("ended")
    period = str(event.get("period") or "").upper()
    is_ended_confirmed = (
        stage == "ENDED_WAITING_SETTLE"
        or ev_ended is True
        or period in ("FT", "VFT", "F", "FINAL", "AET", "PEN")
    )

    if not is_ended_confirmed:
        for amb in AMBIGUOUS_RULE_WORDS:
            if amb in desc:
                reasons.append(f"条款含主观裁定词({amb})")
        if reasons:
            return "DANGER_TRAP", reasons

        # 规则兜底条款降级检查：仅在未确认终场时生效
        matched_fallback = [w for w in FALLBACK_CAUTION_WORDS if w in desc]
        if matched_fallback:
            fb_reasons = [f"规则兜底条款降级({', '.join(matched_fallback)})"]
            if has_uma_proposed:
                fb_reasons.append("UMA处于proposed未终审")
            return "CAUTION_VERIFY", fb_reasons

    if has_uma_proposed:
        return "CAUTION_VERIFY", ["UMA处于proposed未终审"]

    # 检查是否符合铁规则白名单
    is_safe_source = any(dom in res_src or dom in desc for dom in SAFE_SOURCE_DOMAINS)
    is_sports_game = bool(
        market.get("sportsMarketType")
        or fee_type == "sports_fees_v3"
        or any(tag in (event.get("seriesSlug") or "").lower() for tag in ("nfl", "nba", "nhl", "mlb", "cfb", "cbb", "soccer", "epl", "ucl", "atp", "wta", "ufc"))
    )
    # 剔除漫长的赛季总冠军盘（虽然是体育但非单场尾盘）
    is_season_futures = any(w in q for w in ("finals", "championship", "super bowl", "world series", "stanley cup", "mvp", "win the 2027", "win the 2028"))

    if (is_safe_source or is_sports_game or fee_type in OBJECTIVE_FEE_TYPES) and not is_season_futures:
        tags = []
        if is_sports_game:
            tags.append("客观体育盘")
        elif fee_type in OBJECTIVE_FEE_TYPES:
            tags.append(f"客观数据({fee_type})")
        if is_safe_source:
            tags.append("官方权威数据源")
        return "SAFE_OBJECTIVE", tags or ["客观规则"]

    return "CAUTION_VERIFY", ["非标准白名单，需人工核对条款"]


def extract_true_end_dt(market: dict, event: dict) -> Optional[datetime]:
    """
    修复 Polymarket 气象盘 endDate 固定写 12:00 UTC 占位符的陷阱：
    - 若 resolutionSource 含 aviationweather.gov 的 date=YYYY-MM-DDTHH:MM:SSZ（通常为当地午夜+3h），
      取 date - 2.5h（即当地午夜后 30 分钟，全天 METAR 实测最高温已物理锁定）作为真实截止时间；
    - 其他 weather_fees 盘若无明确时间戳，在 12:00 UTC 基础上保守加 18 小时覆盖欧美时区。
    """
    end_dt = parse_iso(market.get("endDate") or event.get("endDate"))
    res_src = str(market.get("resolutionSource") or event.get("resolutionSource") or "")
    fee_type = str(market.get("feeType") or "").lower()

    m = re.search(r"date=(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z)", res_src)
    if m:
        url_dt = parse_iso(m.group(1))
        if url_dt:
            true_dt = url_dt - timedelta(hours=2, minutes=55)
            return max(end_dt, true_dt) if end_dt else true_dt

    if fee_type == "weather_fees" and end_dt and end_dt.hour == 12 and end_dt.minute == 0:
        return end_dt + timedelta(hours=18)

    return end_dt


def is_sports_market(market: dict, event: dict) -> bool:
    """
    识别体育赛事单场盘口（Polymarket 体育盘的 endDate 填的是开赛时间而非完赛时间，
    因此必须严格依赖官方 ended=True / period=FT/VFT/FINAL，绝不能靠 now > endDate 判完赛）。
    """
    fee_type = str(market.get("feeType") or "").lower()
    if market.get("sportsMarketType") or fee_type.startswith("sports"):
        return True
    if event.get("gameId") is not None or event.get("gameStartTime") or event.get("period") or event.get("score"):
        return True
    q = (market.get("question") or "").lower()
    if any(tok in q for tok in (" vs. ", " vs ", "spread:", "o/u ", "moneyline")):
        return True
    res_src = (market.get("resolutionSource") or event.get("resolutionSource") or "").lower()
    if any(dom in res_src for dom in ("nba.com", "nfl.com", "nhl.com", "mlb.com", "ncaa.com", "espn.com", "fifa.com", "uefa.com", "flashscore", "sofascore", "atptour.com", "wtatennis.com", "ufc.com", "euroleague")):
        return True
    return False


def determine_event_stage(market: dict, event: dict, now: datetime) -> Tuple[str, Optional[float]]:
    """
    判定盘口所处阶段及距离真实截止时间的小时数（负数=已过真实截止时间）：
      - ENDED_WAITING_SETTLE: 体育赛事官方明确标记 ended=True / period=FT/VFT/F
      - LIVE_IN_PLAY:         体育赛事未见官方终场标记（含刚开赛/进行中）→ 严禁当已完赛尾盘！
      - POST_END_DATE:        非体育盘，且已过真实截止时间（含气象当地午夜修正）
      - NEAR_EXPIRY:          距离真实截止时间 <= max_hours
      - FAR_FUTURE:           距离截止太远
    """
    end_dt = extract_true_end_dt(market, event)
    hours_to_end = (end_dt - now).total_seconds() / 3600.0 if end_dt else None

    ev_live = event.get("live")
    ev_ended = event.get("ended")
    period = str(event.get("period") or "").upper()

    if ev_ended is True or period in ("FT", "VFT", "F", "FINAL", "AET", "PEN"):
        return "ENDED_WAITING_SETTLE", hours_to_end
    if is_sports_market(market, event):
        # 体育盘在官方明确标记 ended=True / FT 之前，一律不允许按 POST_END_DATE 放行
        if hours_to_end is not None and hours_to_end > 0 and ev_live is not True:
            return "NEAR_EXPIRY", hours_to_end
        return "LIVE_IN_PLAY", hours_to_end
    if ev_live is True and ev_ended is not True:
        return "LIVE_IN_PLAY", hours_to_end
    if hours_to_end is not None and hours_to_end < 0:
        return "POST_END_DATE", hours_to_end
    return "NEAR_EXPIRY", hours_to_end


def fetch_candidate_markets(max_hours: float, min_price: float, max_price: float, max_pages: int = 8) -> Tuple[List[dict], int]:
    """
    双通道拉取活跃盘口（避免只按交易量排序漏掉刚结束的中小成交盘口）：
      通道 1：按 24h 交易量降序拉取前 max_pages*100 条
      通道 2：按 endDate 升序（即将到期 / 刚过期）拉取前 400 条
    """
    seen: Dict[str, dict] = {}
    session = requests.Session()
    now = utc_now()

    queries = [
        # 通道 1：专门扫描「已过截止时间（最近 5 天内结束、仍在交易等结算）」的高成交盘口
        {"order": "volume24hr", "ascending": "false", "pages": 6,
         "end_date_min": (now - timedelta(days=5)).strftime("%Y-%m-%dT%H:%M:%SZ"),
         "end_date_max": now.strftime("%Y-%m-%dT%H:%M:%SZ")},
        # 通道 2：按 24h 交易量扫全市场头部（捕获 endDate 设为未来但提前完赛的体育盘）
        {"order": "volume24hr", "ascending": "false", "pages": max_pages},
        # 通道 3：即将到期盘口（供 --include-near 使用）
        {"order": "endDate", "ascending": "true", "pages": 3,
         "end_date_min": now.strftime("%Y-%m-%dT%H:%M:%SZ"),
         "end_date_max": (now + timedelta(hours=max_hours)).strftime("%Y-%m-%dT%H:%M:%SZ")},
    ]

    for q_cfg in queries:
        pages = q_cfg.pop("pages")
        for page in range(pages):
            params = {
                "active": "true",
                "closed": "false",
                "limit": 100,
                "offset": page * 100,
                **q_cfg,
            }
            try:
                r = session.get(f"{GAMMA_API}/markets", params=params, timeout=15)
                if r.status_code != 200:
                    break
                batch = r.json()
                if not batch:
                    break
                for m in batch:
                    mid = str(m.get("id"))
                    if mid not in seen:
                        seen[mid] = m
                if len(batch) < 100:
                    break
            except Exception:
                break

    total_scanned = len(seen)
    pre_filtered: List[dict] = []

    for m in seen.values():
        if not m.get("enableOrderBook") or not m.get("acceptingOrders"):
            continue
        prices = [float(x) for x in safe_json_loads(m.get("outcomePrices"), [])]
        outcomes = safe_json_loads(m.get("outcomes"), [])
        tokens = safe_json_loads(m.get("clobTokenIds"), [])
        if not prices or len(prices) != len(tokens):
            continue

        mx = max(prices)
        # 放宽预筛下限到 min_price - 0.02，最终以 CLOB 真实卖盘为准
        if not (min_price - 0.02 <= mx <= 0.9985):
            continue

        idx = prices.index(mx)
        ev = (m.get("events") or [{}])[0]
        stage, hours_to_end = determine_event_stage(m, ev, now)

        # 过滤太遥远的盘口（默认 > max_hours）
        if hours_to_end is not None and hours_to_end > max_hours and stage != "ENDED_WAITING_SETTLE":
            continue
        # 过滤过期太久（> 7 天）的僵尸/争议卡死盘口
        if hours_to_end is not None and hours_to_end < -168:
            continue

        pre_filtered.append({
            "market": m,
            "event": ev,
            "outcome_idx": idx,
            "outcome": outcomes[idx] if idx < len(outcomes) else f"Outcome_{idx}",
            "token_id": str(tokens[idx]),
            "gamma_price": mx,
            "stage": stage,
            "hours_to_end": hours_to_end,
        })

    return pre_filtered, total_scanned


def fetch_orderbook(token_id: str) -> Optional[dict]:
    try:
        r = requests.get(f"{CLOB_API}/book", params={"token_id": token_id}, timeout=10)
        if r.status_code == 200:
            return r.json()
    except Exception:
        return None
    return None


def simulate_buy_on_book(book: dict, budget_usd: float, max_ask: float) -> Optional[dict]:
    """
    在真实 CLOB 卖盘（asks）上模拟买入 budget_usd 美元，严格按价格升序撮合。
    """
    raw_asks = book.get("asks") or []
    raw_bids = book.get("bids") or []
    if not raw_asks:
        return None

    asks = sorted(
        [(float(a["price"]), float(a["size"])) for a in raw_asks if float(a["size"]) > 0],
        key=lambda x: x[0],
    )
    bids = sorted(
        [(float(b["price"]), float(b["size"])) for b in raw_bids if float(b["size"]) > 0],
        key=lambda x: x[0],
        reverse=True,
    )

    best_ask = asks[0][0]
    best_bid = bids[0][0] if bids else 0.0
    if best_ask > max_ask:
        return None

    remaining_usd = budget_usd
    total_cost = 0.0
    total_shares = 0.0
    depth_below_cap_usd = 0.0

    for price, size in asks:
        if price > max_ask:
            break
        level_usd = price * size
        depth_below_cap_usd += level_usd
        if remaining_usd > 0:
            take_usd = min(remaining_usd, level_usd)
            take_shares = take_usd / price
            total_cost += take_usd
            total_shares += take_shares
            remaining_usd -= take_usd

    if total_shares <= 0 or total_cost < 5.0:
        return None

    vwap = total_cost / total_shares
    return {
        "best_bid": best_bid,
        "best_ask": best_ask,
        "vwap_ask": vwap,
        "fill_usd": total_cost,
        "shares": total_shares,
        "depth_below_cap_usd": depth_below_cap_usd,
        "tick_size": float(book.get("tick_size") or 0.001),
        "min_order_size": float(book.get("min_order_size") or 5.0),
    }


def run_scan(
    budget_usd: float = 140.0,
    min_price: float = 0.95,
    max_ask: float = 0.996,
    max_hours: float = 48.0,
    min_depth_usd: float = 20.0,
    min_net_roi_pct: float = 0.3,
    residual_risk_pct: float = RESIDUAL_RISK_PCT,
    include_caution: bool = False,
    include_live: bool = False,
    include_near: bool = False,
    record: bool = False,
    show_rules: bool = False,
) -> List[dict]:
    candidates, total_scanned = fetch_candidate_markets(
        max_hours=max_hours, min_price=min_price, max_price=max_ask
    )

    # 先按安全评级和阶段过滤，减少无意义的 CLOB 请求
    eligible: List[dict] = []
    rejected_stats = {"DANGER_TRAP": 0, "LIVE_IN_PLAY": 0, "NEAR_EXPIRY": 0, "CAUTION_VERIFY": 0, "PENDING_RULE": 0}

    for c in candidates:
        tier, reasons = classify_safety(c["market"], c["event"], stage=c["stage"])
        c["safety_tier"] = tier
        c["safety_reasons"] = reasons

        # 命中兜底条款降级词后，仅在 stage != ENDED_WAITING_SETTLE 时禁止使用 POST_END_DATE，改标 PENDING_RULE（--record 默认拒收）
        if c["stage"] != "ENDED_WAITING_SETTLE" and tier == "CAUTION_VERIFY" and any("规则兜底条款降级" in r_txt or "UMA处于proposed" in r_txt for r_txt in reasons):
            if c["stage"] == "POST_END_DATE":
                c["stage"] = "PENDING_RULE"

        if tier == "DANGER_TRAP":
            rejected_stats["DANGER_TRAP"] += 1
            continue
        if c["stage"] == "LIVE_IN_PLAY" and not include_live:
            rejected_stats["LIVE_IN_PLAY"] += 1
            continue
        if c["stage"] == "NEAR_EXPIRY" and not include_near:
            rejected_stats["NEAR_EXPIRY"] += 1
            continue
        if c["stage"] == "PENDING_RULE" and not include_caution:
            rejected_stats["PENDING_RULE"] += 1
            continue
        if tier == "CAUTION_VERIFY" and not include_caution:
            rejected_stats["CAUTION_VERIFY"] += 1
            continue
        eligible.append(c)

    # 并发查询真实 CLOB 订单簿
    books: Dict[str, Optional[dict]] = {}
    with ThreadPoolExecutor(max_workers=12) as pool:
        futs = {pool.submit(fetch_orderbook, c["token_id"]): c["token_id"] for c in eligible}
        for fut in as_completed(futs):
            tid = futs[fut]
            books[tid] = fut.result()

    # 读取历史同 stage 真实锁仓中位数（废除 24h 常数）
    ro_conn = init_db(readonly=True) if os.path.exists(DB_PATH) else init_db()
    stage_lockup_cache: Dict[str, float] = {}
    for st_name in ("ENDED_WAITING_SETTLE", "POST_END_DATE", "NEAR_EXPIRY", "PENDING_RULE", "LIVE_IN_PLAY"):
        stage_lockup_cache[st_name] = get_stage_median_lockup_hours(ro_conn, st_name)
    ro_conn.close()

    results: List[dict] = []
    for c in eligible:
        book = books.get(c["token_id"])
        if not book:
            continue
        sim = simulate_buy_on_book(book, budget_usd=budget_usd, max_ask=max_ask)
        if not sim:
            continue
        if sim["vwap_ask"] < min_price or sim["depth_below_cap_usd"] < min_depth_usd:
            continue

        m = c["market"]
        ev = c["event"]
        fee_per_share, fee_rate = calc_polymarket_fee_per_share(
            sim["vwap_ask"], m.get("feeSchedule"), bool(m.get("feesEnabled"))
        )
        taker_fee_usd = fee_per_share * sim["shares"]
        # 全赢情景净利（仅用于最低盘口点差门槛判断与参考，不作为 expected_net_usd 写库）
        full_win_gross_usd = sim["shares"] * 1.0 - sim["fill_usd"]
        taker_net_usd = full_win_gross_usd - taker_fee_usd
        maker_net_usd = full_win_gross_usd  # takerOnly=True 时 Maker 挂单 0 手续费

        # 市场概率口径预期净利：mid = (best_bid + best_ask) / 2
        mid_price = (sim["best_bid"] + sim["best_ask"]) / 2.0 if sim["best_bid"] > 0 else sim["best_ask"]
        expected_net_usd_market = sim["shares"] * mid_price - sim["fill_usd"] - taker_fee_usd

        taker_roi_pct = (taker_net_usd / sim["fill_usd"]) * 100.0
        maker_roi_pct = (maker_net_usd / sim["fill_usd"]) * 100.0
        if taker_roi_pct < min_net_roi_pct:
            continue

        # 真实历史同 stage 锁仓中位数（废除 24h 常数）
        h = c["hours_to_end"]
        hist_median_h = stage_lockup_cache.get(c["stage"], 12.0)
        if c["stage"] in ("ENDED_WAITING_SETTLE", "POST_END_DATE") or h is None or h <= 0:
            est_lockup_hours = hist_median_h
        else:
            est_lockup_hours = h + hist_median_h

        lockup_days = max(est_lockup_hours / 24.0, 1e-6)
        sort_ev_per_day = expected_net_usd_market / lockup_days

        res_src = extract_resolution_source(m, ev)
        slug = ev.get("slug") or m.get("slug") or ""

        results.append({
            "market_id": str(m.get("id")),
            "market_obj": m,
            "condition_id": m.get("conditionId") or "",
            "token_id": c["token_id"],
            "slug": slug,
            "url": f"https://polymarket.com/event/{slug}" if slug else "",
            "question": m.get("question") or "",
            "outcome": c["outcome"],
            "safety_tier": c["safety_tier"],
            "safety_reasons": c["safety_reasons"],
            "stage": c["stage"],
            "hours_to_end": h,
            "end_date": m.get("endDate") or "",
            "score": ev.get("score") or "",
            "period": ev.get("period") or "",
            "resolution_source": res_src,
            "description": (m.get("description") or ev.get("description") or "").strip(),
            "best_bid": sim["best_bid"],
            "best_ask": sim["best_ask"],
            "mid_price": mid_price,
            "vwap_ask": sim["vwap_ask"],
            "fill_usd": sim["fill_usd"],
            "shares": sim["shares"],
            "depth_below_cap_usd": sim["depth_below_cap_usd"],
            "fee_rate": fee_rate,
            "fee_per_share": fee_per_share,
            "taker_fee_usd": taker_fee_usd,
            "taker_net_usd": taker_net_usd,
            "expected_net_usd_market": expected_net_usd_market,
            "maker_net_usd": maker_net_usd,
            "taker_roi_pct": taker_roi_pct,
            "maker_roi_pct": maker_roi_pct,
            "est_lockup_hours": est_lockup_hours,
            "sort_ev_per_day": sort_ev_per_day,
            "volume24hr": float(m.get("volume24hr") or 0.0),
        })

    # 排序：优先已完赛/已过截止时间的铁规则，再按 expected_net_usd_market / 天数（正数优先）排序
    stage_rank = {"ENDED_WAITING_SETTLE": 0, "POST_END_DATE": 1, "NEAR_EXPIRY": 2, "PENDING_RULE": 3, "LIVE_IN_PLAY": 4}
    tier_rank = {"SAFE_OBJECTIVE": 0, "CAUTION_VERIFY": 1}
    results.sort(
        key=lambda x: (
            tier_rank.get(x["safety_tier"], 9),
            stage_rank.get(x["stage"], 9),
            0 if x["sort_ev_per_day"] > 0 else 1,
            -x["sort_ev_per_day"],
        )
    )

    # 打印扫描摘要
    now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    print("=" * 84)
    print(f" Polymarket 铁规则尾盘扫货雷达 | {now_str} | 单笔探测预算: ${budget_usd:.0f} (约 ¥{budget_usd*USD_TO_CNY:.0f})")
    print("=" * 84)
    print(
        f" 扫描活跃盘口: {total_scanned} | 价格带初筛: {len(candidates)} | "
        f"拦截雷区: {rejected_stats['DANGER_TRAP']} | 拦截直播盘: {rejected_stats['LIVE_IN_PLAY']} | "
        f"跳过未到期: {rejected_stats['NEAR_EXPIRY']} | 拦截规则降级: {rejected_stats['PENDING_RULE'] + rejected_stats['CAUTION_VERIFY']} | "
        f"CLOB 实盘过审: {len(results)}"
    )
    print("-" * 84)

    if not results:
        print(" 当前时刻暂无满足「铁规则 + 真实卖盘深度 + 扣费正收益」的尾盘机会（正常现象，说明风控生效）。")
    else:
        for i, r in enumerate(results, 1):
            stage_cn = {
                "ENDED_WAITING_SETTLE": "[已完赛待结算]",
                "POST_END_DATE": "[已过截止时间]",
                "PENDING_RULE": "[规则待复核]",
                "NEAR_EXPIRY": f"[距截止 {r['hours_to_end']:.1f}h]" if r["hours_to_end"] is not None else "[临期]",
                "LIVE_IN_PLAY": f"[直播中 {r['period']} {r['score']}]",
            }.get(r["stage"], r["stage"])

            tier_cn = "铁规则" if r["safety_tier"] == "SAFE_OBJECTIVE" else "需核对"
            print(f"{i:2d}. [{tier_cn}] {stage_cn} {r['question']}")
            print(
                f"    买入方向: 【{r['outcome']}】 | 卖一: ${r['best_ask']:.4f} | 吃单均价(VWAP): ${r['vwap_ask']:.4f} | "
                f"买一: ${r['best_bid']:.4f} | 中间价(mid): ${r['mid_price']:.4f}"
            )
            print(
                f"    可吃深度(≤${max_ask}): ${r['depth_below_cap_usd']:,.1f} | "
                f"探测投入: ${r['fill_usd']:.1f} → 市场概率预期净利: ${r['expected_net_usd_market']:+.2f} | "
                f"全赢情景净利: +${r['taker_net_usd']:.2f} (+{r['taker_roi_pct']:.2f}%)"
            )
            print(
                f"    手续费率: {r['fee_rate']*100:.1f}% (Taker扣 ${r['taker_fee_usd']:.3f}) | "
                f"历史同阶段锁仓中位数: {r['est_lockup_hours']:.1f}h | 24h成交: ${r['volume24hr']:,.0f}"
            )
            print(f"    官方结算源: {r['resolution_source']}")
            if r["url"]:
                print(f"    盘口链接: {r['url']}")
            if show_rules and r["description"]:
                snippet = r["description"].replace("\n", " ")[:220]
                print(f"    规则摘要: {snippet}...")
            print()

    # 写扫描日志至独立 scan_logs.jsonl（不写 DB 的 scan_logs 表）；仅在有新单入库时才写入 paper_trades.db
    best_sort_score = results[0]["sort_ev_per_day"] if results else 0.0
    recorded_cnt = 0
    skipped_cap_notes: List[str] = []
    skipped_verify_notes: List[str] = []
    verify_passed = 0
    verify_refuted = 0
    verify_unverifiable = 0
    to_insert: List[Tuple[Any, ...]] = []

    if record:
        # 只读加载已有台账以判定去重 + 70% 总敞口 & 同源 1 笔闸门（无新单时不打开写连接，保持 .db 字节不变）
        if os.path.exists(DB_PATH):
            ro_conn = init_db(readonly=True)
            ro_conn.row_factory = sqlite3.Row
            existing_rows = ro_conn.execute("SELECT * FROM paper_trades ORDER BY id ASC").fetchall()
            ro_conn.close()
        else:
            existing_rows = []

        existing_keys = {(str(x["market_id"]), str(x["token_id"])) for x in existing_rows}
        wallet_state = replay_wallet_state(existing_rows, initial_usd=budget_usd, max_pos_pct=0.35)
        open_positions = wallet_state["open_positions"]
        cur_cash = wallet_state["cash"]
        today_utc = utc_now().strftime("%Y-%m-%d")

        for r in results:
            if r["safety_tier"] != "SAFE_OBJECTIVE":
                continue
            # 模拟盘默认只记录「已完赛/已过截止时间」的真正确定性尾盘，拒绝 PENDING_RULE / NEAR_EXPIRY
            if r["stage"] not in ("ENDED_WAITING_SETTLE", "POST_END_DATE"):
                continue
            if (str(r["market_id"]), str(r["token_id"])) in existing_keys:
                continue

            # 独立事实核验层（fail-closed：仅 VERIFIED 才允许进入写库流程）
            vr: VerifyResult = verify_outcome(r["market_obj"], r["outcome"])
            if vr.status != "VERIFIED":
                if vr.status == "REFUTED":
                    verify_refuted += 1
                else:
                    verify_unverifiable += 1
                skipped_verify_notes.append(f"VERIFY_{vr.status}({r['market_id']}:{r['outcome']}):{vr.source}")
                continue
            verify_passed += 1

            # 残余风险闸门: (1 - ask) - fee_per_share > RESIDUAL_RISK_PCT * ask
            ask_p = float(r["vwap_ask"])
            fee_ps = float(r.get("fee_per_share") or 0.0)
            if (1.0 - ask_p) - fee_ps <= residual_risk_pct * ask_p:
                skipped_verify_notes.append(f"RESIDUAL_RISK({r['market_id']}:ask={ask_p:.4f})")
                continue

            locked_cost = sum(p["cost"] for p in open_positions.values())
            equity = cur_cash + locked_cost
            avail = min(cur_cash, equity * 0.35, float(r["fill_usd"]))
            src_key, slug_key = get_source_keys(r["resolution_source"], r["slug"], market_id=r["market_id"])

            exceeds_total_exposure = (locked_cost + avail) > (equity * MAX_TOTAL_EXPOSURE_PCT + 1e-9)
            same_source_cnt = sum(
                1 for p in open_positions.values()
                if (src_key and p["src_key"] == src_key) or (slug_key and p["slug_key"] == slug_key)
            )
            exceeds_same_source = same_source_cnt >= MAX_SAME_SOURCE_POSITIONS

            # 闸门跳过的盘口不写入 paper_trades（避免污染总记录数），改为记入 scan_logs.jsonl 的 notes
            if avail < 10.0 or exceeds_total_exposure or exceeds_same_source:
                reason_tag = "CASH" if avail < 10.0 else ("EXPOSURE_CAP" if exceeds_total_exposure else "SAME_SOURCE_CAP")
                skipped_cap_notes.append(f"SKIPPED_CAP({reason_tag}):{r['market_id']}:{r['outcome']}")
                continue

            existing_keys.add((str(r["market_id"]), str(r["token_id"])))
            to_insert.append((
                utc_now().isoformat(), r["market_id"], r["condition_id"], r["token_id"], r["slug"],
                r["question"], r["outcome"], r["safety_tier"], r["stage"], r["resolution_source"],
                r["end_date"], budget_usd, r["fill_usd"], r["shares"], r["best_ask"], r["vwap_ask"],
                r["fee_rate"], r["taker_fee_usd"], r["expected_net_usd_market"], r["est_lockup_hours"],
                0.0, vr.status, vr.source, vr.evidence, vr.checked_at,
            ))
            cur_cash -= avail
            open_positions[-len(to_insert)] = {
                "cost": avail,
                "src_key": src_key,
                "slug_key": slug_key,
                "day": today_utc,
            }

        if to_insert:
            conn = init_db()
            ensure_paper_trades_verify_columns(conn)
            for params in to_insert:
                try:
                    before_changes = conn.total_changes
                    conn.execute("""
                        INSERT OR IGNORE INTO paper_trades (
                            created_at, market_id, condition_id, token_id, slug, question, outcome,
                            safety_tier, stage, resolution_source, end_date,
                            budget_usd, fill_usd, shares, best_ask, vwap_ask, fee_rate,
                            taker_fee_usd, expected_net_usd, est_lockup_hours, est_apr_pct, status, notes,
                            verify_status, verify_source, verify_evidence, verified_at
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'OPEN', NULL, ?, ?, ?, ?)
                    """, params)
                    if conn.total_changes > before_changes:
                        recorded_cnt += 1
                except Exception:
                    pass
            conn.commit()
            conn.close()

    all_notes = skipped_verify_notes + skipped_cap_notes
    notes_str = "; ".join(all_notes) if all_notes else None
    append_scan_log_jsonl({
        "scanned_at": utc_now().isoformat(),
        "markets_scanned": total_scanned,
        "raw_candidates": len(candidates),
        "safe_passed": len(results),
        "best_ev_per_day": best_sort_score,
        "notes": notes_str,
    })

    if record:
        print(f" [验证] 通过 {verify_passed} / 拒绝 {verify_refuted} / 无法验证 {verify_unverifiable}")
        print(f" [模拟盘] 新增入库 {recorded_cnt} 笔，闸门跳过 {len(skipped_cap_notes)} 笔（扫描日志已追加至 scan_logs.jsonl）。")
    return results


def replay_wallet_state(
    all_rows: List[sqlite3.Row],
    initial_usd: float = 140.0,
    max_pos_pct: float = 0.35,
    cost_per_roundtrip_pct: float = DEFAULT_COST_PER_ROUNDTRIP_PCT,
) -> Dict[str, Any]:
    """
    严格按时间顺序离线回放真实小资金钱包：
    - 单笔上限: avail = min(cash, equity * max_pos_pct, fill_usd)（保持 35% 不变）
    - 闸门 a: 总敞口上限 sum(在途 cost) + avail <= equity * MAX_TOTAL_EXPOSURE_PCT (70%)
    - 闸门 b: 同源上限 同一 resolution_source / slug 去数字前缀在途 <= MAX_SAME_SOURCE_POSITIONS (1)
    - 在途预期值严格按市场概率口径 calc_market_expected_net_usd() 累加（绝不按 100% 全赢）
    """
    events: List[Tuple[str, int, str, sqlite3.Row]] = []
    for r in all_rows:
        if r["status"] in ("SKIPPED_CAP", "PROPOSED") or (r["notes"] and "SKIPPED_CAP" in str(r["notes"])):
            continue
        events.append((r["created_at"], 1, "OPEN", r))
        if r["settled_at"] and r["status"] in ("WON", "LOST", "TIE_50_50"):
            # 同一时间戳优先结算回款（priority 0）再开新仓（priority 1）
            events.append((r["settled_at"], 0, "SETTLE", r))
    events.sort(key=lambda x: (x[0], x[1], x[3]["id"]))

    cash = initial_usd
    positions: Dict[int, Dict[str, Any]] = {}
    taken_log: List[Dict[str, Any]] = []
    skipped_log: List[Dict[str, Any]] = []
    realized_pnl = 0.0
    settled_taken_vol = 0.0
    settled_won = 0
    settled_lost = 0
    peak_exposure_pct = 0.0

    for _, _, kind, r in events:
        rid = r["id"]
        if kind == "OPEN":
            locked = sum(p["cost"] for p in positions.values())
            equity = cash + locked
            max_pos = equity * max_pos_pct
            avail = min(cash, max_pos, float(r["fill_usd"]))
            src_key, slug_key = get_source_keys(r["resolution_source"], r["slug"], market_id=str(r["market_id"]))
            day = str(r["created_at"])[:10]

            if avail < 10.0 or float(r["fill_usd"]) <= 0:
                skipped_log.append({"id": rid, "day": day, "reason": "CASH", "question": r["question"]})
                continue

            # 闸门 a：总敞口上限 <= equity * MAX_TOTAL_EXPOSURE_PCT (70%)
            if (locked + avail) > (equity * MAX_TOTAL_EXPOSURE_PCT + 1e-9):
                skipped_log.append({"id": rid, "day": day, "reason": f"SKIPPED_CAP(总敞口>{MAX_TOTAL_EXPOSURE_PCT*100:.0f}%)", "question": r["question"]})
                continue

            # 闸门 b：同源相关性上限 <= 1 笔在途（同一 resolution_source 域名或同一 slug 去数字前缀）
            same_source_cnt = sum(
                1 for p in positions.values()
                if (src_key and p["src_key"] == src_key) or (slug_key and p["slug_key"] == slug_key)
            )
            if same_source_cnt >= MAX_SAME_SOURCE_POSITIONS:
                skipped_log.append({"id": rid, "day": day, "reason": "SKIPPED_CAP(同源在途>=1)", "question": r["question"]})
                continue

            ratio = avail / float(r["fill_usd"])
            exp_net_mkt = calc_market_expected_net_usd(r) * ratio
            cash -= avail
            new_locked = locked + avail
            exp_pct = (new_locked / equity * 100.0) if equity > 0 else 0.0
            if exp_pct > peak_exposure_pct:
                peak_exposure_pct = exp_pct

            positions[rid] = {
                "cost": avail,
                "ratio": ratio,
                "exp_net_market": exp_net_mkt,
                "src_key": src_key,
                "slug_key": slug_key,
                "day": day,
            }
            taken_log.append({
                "id": rid,
                "day": day,
                "cost": avail,
                "exp_net_market": exp_net_mkt,
                "real_net": None,
                "status": r["status"],
                "src_key": src_key,
                "exp_pct": exp_pct,
                "question": r["question"],
            })
        elif kind == "SETTLE" and rid in positions:
            pos = positions.pop(rid)
            real_net = float(r["realized_net_usd"] or 0.0) * pos["ratio"]
            cash += pos["cost"] + real_net
            realized_pnl += real_net
            settled_taken_vol += pos["cost"]
            if r["status"] == "WON":
                settled_won += 1
            elif r["status"] in ("LOST", "TIE_50_50"):
                settled_lost += 1
            for item in taken_log:
                if item["id"] == rid:
                    item["real_net"] = real_net
                    break

    locked_cost = sum(p["cost"] for p in positions.values())
    open_exp_market = sum(p["exp_net_market"] for p in positions.values())
    cost_pct = cost_per_roundtrip_pct / 100.0
    realized_after_cost = realized_pnl - settled_taken_vol * cost_pct
    realized_equity = initial_usd + realized_pnl
    realized_equity_after_cost = initial_usd + realized_after_cost
    projected_equity_market = realized_equity + open_exp_market

    return {
        "initial_usd": initial_usd,
        "max_pos_pct": max_pos_pct,
        "cost_per_roundtrip_pct": cost_per_roundtrip_pct,
        "cash": cash,
        "open_positions": positions,
        "locked_cost": locked_cost,
        "open_exp_market": open_exp_market,
        "realized_pnl": realized_pnl,
        "realized_after_cost": realized_after_cost,
        "settled_taken_vol": settled_taken_vol,
        "realized_equity": realized_equity,
        "realized_equity_after_cost": realized_equity_after_cost,
        "projected_equity_market": projected_equity_market,
        "peak_exposure_pct": peak_exposure_pct,
        "taken_log": taken_log,
        "skipped_log": skipped_log,
        "settled_won": settled_won,
        "settled_lost": settled_lost,
    }


def print_wallet_simulation(
    all_rows: List[sqlite3.Row],
    initial_usd: float = 140.0,
    max_pos_pct: float = 0.35,
    cost_per_roundtrip_pct: float = DEFAULT_COST_PER_ROUNDTRIP_PCT,
    verbose: bool = False,
) -> Dict[str, Any]:
    """
    【B 真实钱包回放】打印按 35% 单票上限 + 70% 总敞口上限 + 同源 1 笔上限的真实钱包收益。
    """
    st = replay_wallet_state(
        all_rows,
        initial_usd=initial_usd,
        max_pos_pct=max_pos_pct,
        cost_per_roundtrip_pct=cost_per_roundtrip_pct,
    )
    if not all_rows:
        return st

    realized_pct = (st["realized_pnl"] / initial_usd) * 100.0 if initial_usd > 0 else 0.0
    after_cost_pct = (st["realized_after_cost"] / initial_usd) * 100.0 if initial_usd > 0 else 0.0
    projected_pct = ((st["realized_pnl"] + st["open_exp_market"]) / initial_usd) * 100.0 if initial_usd > 0 else 0.0
    skipped_cap_cnt = sum(1 for x in st["skipped_log"] if "SKIPPED_CAP" in x["reason"])
    skipped_cash_cnt = sum(1 for x in st["skipped_log"] if x["reason"] == "CASH")

    print(
        f" 【B 真实钱包回放】初始本金: ${initial_usd:.2f} (¥{initial_usd*USD_TO_CNY:.1f}) | "
        f"单票上限: {max_pos_pct*100:.0f}% | 总敞口上限: {MAX_TOTAL_EXPOSURE_PCT*100:.0f}% | 同源上限: {MAX_SAME_SOURCE_POSITIONS}笔"
    )
    print(
        f"   已实现净利: 扣 bridge 前 ${st['realized_pnl']:+.2f} (¥{st['realized_pnl']*USD_TO_CNY:+.1f}, {realized_pct:+.2f}%) / "
        f"扣 {cost_per_roundtrip_pct:.2f}% 成本后 ${st['realized_after_cost']:+.2f} (¥{st['realized_after_cost']*USD_TO_CNY:+.1f}, {after_cost_pct:+.2f}%)"
    )
    print(
        f"   已落袋净值: 扣前 ${st['realized_equity']:.2f} / 扣后 ${st['realized_equity_after_cost']:.2f} | "
        f"可用现金: ${st['cash']:.2f} | 在途持仓({len(st['open_positions'])}笔): ${st['locked_cost']:.2f} | "
        f"在途占权益峰值: {st['peak_exposure_pct']:.2f}%"
    )
    print(
        f"   在途预期净利(市场概率口径): ${st['open_exp_market']:+.2f} (¥{st['open_exp_market']*USD_TO_CNY:+.1f}) → "
        f"含在途净值: ${st['projected_equity_market']:.2f} ({projected_pct:+.2f}%)"
    )
    print(
        f"   钱包实买: {len(st['taken_log'])} 笔 (已结算 {st['settled_won']}胜/{st['settled_lost']}负, 实买成交额 ${st['settled_taken_vol']:.2f}) | "
        f"风控闸门跳过(SKIPPED_CAP): {skipped_cap_cnt} 笔 | 现金不足跳过: {skipped_cash_cnt} 笔"
    )

    if verbose:
        print("-" * 84)
        print("   [实买明细]")
        for t in st["taken_log"]:
            pnl_txt = f"实赚 ${t['real_net']:+.2f}" if t["real_net"] is not None else f"市场预期 ${t['exp_net_market']:+.2f}"
            print(
                f"     #{t['id']:03d} [{t['day']}] 实买 ${t['cost']:.2f} (敞口 {t['exp_pct']:.1f}%) | "
                f"{pnl_txt} | 源: {t['src_key']} | {t['question'][:38]}"
            )
        if st["skipped_log"]:
            print("   [跳过明细]")
            for s in st["skipped_log"]:
                print(f"     #{s['id']:03d} [{s['day']}] {s['reason']} | {s['question'][:46]}")
    print("=" * 84)
    return st


def is_market_proposed_unfinalized(market: dict) -> bool:
    """
    判定盘口是否处于 UMA proposed 未终审状态：
    必须优先读 umaResolutionStatus（Gamma 实际字段），兼容回退 resolutionStatus。
    """
    uma_list = [str(s).lower() for s in safe_json_loads(market.get("umaResolutionStatuses"), [])]
    uma_status = str(market.get("umaResolutionStatus") or market.get("resolutionStatus") or "").lower()
    return ("proposed" in uma_list) and (uma_status != "resolved")


def summarize_verifiable_coverage_by_feetype(rows: List[sqlite3.Row]) -> str:
    """
    按 feeType 分组统计「已有独立验证器覆盖」的比例（不依赖联网，直接由 resolution_source / question / stage 推断）。
    """
    groups: Dict[str, List[bool]] = {}
    for r in rows:
        src = str(r["resolution_source"] or "").lower()
        q = str(r["question"] or "").lower()
        st = str(r["stage"] or "")
        if "aviationweather.gov" in src or "highest temperature" in q:
            ft = "weather_fees"
            supported = "aviationweather.gov" in src
        elif st == "ENDED_WAITING_SETTLE" or any(d in src for d in ("nba.com", "ncaa.com", "nfl.com", "nhl.com", "mlb.com")) or "o/u" in q or "spread:" in q:
            ft = "sports_fees_v3"
            supported = any(d in src for d in ("nba.com", "wnba.com", "ncaa.com", "nfl.com", "nhl.com", "mlb.com"))
        elif "portwatch.imf.org" in src or "fear-and-greed" in src or "unemployment" in q or "ships transit" in q:
            ft = "economics_fees"
            supported = "portwatch.imf.org" in src
        else:
            ft = "other"
            supported = False
        groups.setdefault(ft, []).append(supported)

    parts = []
    for ft in sorted(groups.keys()):
        arr = groups[ft]
        sup = sum(1 for x in arr if x)
        tot = len(arr)
        pct = (sup / tot * 100.0) if tot else 0.0
        parts.append(f"{ft}: {sup}/{tot} ({pct:.0f}%)")
    return " | ".join(parts) if parts else "无记录"


def settle_paper_trades(
    budget_usd: float = 140.0,
    cost_per_roundtrip_pct: float = DEFAULT_COST_PER_ROUNDTRIP_PCT,
) -> None:
    """
    自动回查 paper_trades.db 中所有 OPEN / PROPOSED 状态的模拟单，核验真实官方结算结果。
    注意：UMA 处于 proposed 且未达 resolved 的盘口不计入已结算胜率，单列展示；
    SKIPPED_CAP 记录显式跳过且不计入 A 区总记录笔数。
    """
    ro_conn = init_db(readonly=True) if os.path.exists(DB_PATH) else init_db()
    ro_conn.row_factory = sqlite3.Row
    pending_rows = ro_conn.execute("SELECT * FROM paper_trades WHERE status IN ('OPEN', 'PROPOSED')").fetchall()

    settled_now = 0
    if pending_rows:
        ro_conn.close()
        conn = init_db()
        conn.row_factory = sqlite3.Row
        changed_db = False
        for row in pending_rows:
            try:
                r = requests.get(f"{GAMMA_API}/markets/{row['market_id']}", timeout=12)
                if r.status_code != 200:
                    continue
                m = r.json()
            except Exception:
                continue

            # UMA 仍处于 proposed 未终审：归入 PROPOSED 栏，不参与已结算统计
            if is_market_proposed_unfinalized(m):
                if row["status"] != "PROPOSED":
                    conn.execute("UPDATE paper_trades SET status = 'PROPOSED' WHERE id = ?", (row["id"],))
                    changed_db = True
                continue

            if not m.get("closed"):
                continue

            tokens = [str(t) for t in safe_json_loads(m.get("clobTokenIds"), [])]
            prices = [float(p) for p in safe_json_loads(m.get("outcomePrices"), [])]
            if row["token_id"] not in tokens:
                continue
            idx = tokens.index(row["token_id"])
            final_p = prices[idx]

            # 确认已彻底结算（接近 1.0 或 0.0 或 0.5 平局退还）
            if final_p >= 0.99:
                payout = row["shares"] * 1.0
                realized = payout - row["fill_usd"] - row["taker_fee_usd"]
                status = "WON"
            elif final_p <= 0.01:
                realized = -row["fill_usd"] - row["taker_fee_usd"]
                status = "LOST"
            elif 0.45 <= final_p <= 0.55:
                payout = row["shares"] * 0.5
                realized = payout - row["fill_usd"] - row["taker_fee_usd"]
                status = "TIE_50_50"
            else:
                continue

            conn.execute("""
                UPDATE paper_trades
                SET status = ?, settled_at = ?, settled_price = ?, realized_net_usd = ?
                WHERE id = ?
            """, (status, utc_now().isoformat(), final_p, realized, row["id"]))
            settled_now += 1
            changed_db = True

        if changed_db:
            conn.commit()
        all_rows_raw = conn.execute("SELECT * FROM paper_trades ORDER BY id DESC").fetchall()
        db_scans = conn.execute("SELECT COUNT(*) AS cnt FROM scan_logs").fetchone()["cnt"]
        conn.close()
    else:
        all_rows_raw = ro_conn.execute("SELECT * FROM paper_trades ORDER BY id DESC").fetchall()
        db_scans = ro_conn.execute("SELECT COUNT(*) AS cnt FROM scan_logs").fetchone()["cnt"]
        ro_conn.close()

    scans = db_scans + count_jsonl_scan_logs()

    # 显式排除历史或意外写入的 SKIPPED_CAP 行，不计入 A 区总记录笔数与结算统计
    all_rows = [x for x in all_rows_raw if x["status"] != "SKIPPED_CAP"]
    won = [x for x in all_rows if x["status"] == "WON"]
    lost = [x for x in all_rows if x["status"] == "LOST"]
    tie = [x for x in all_rows if x["status"] == "TIE_50_50"]
    proposed = [x for x in all_rows if x["status"] == "PROPOSED"]
    still_open = [x for x in all_rows if x["status"] == "OPEN"]
    settled_all = won + lost + tie

    realized_usd = sum(float(x["realized_net_usd"] or 0.0) for x in settled_all)
    settled_fill_usd = sum(float(x["fill_usd"] or 0.0) for x in settled_all)
    cost_pct = cost_per_roundtrip_pct / 100.0
    realized_after_cost = realized_usd - settled_fill_usd * cost_pct
    expected_open_mkt_usd = sum(calc_market_expected_net_usd(x) for x in still_open)
    lockup_stats = get_settled_lockup_stats(settled_all)

    print("=" * 84)
    print(f" 【A 盘口探测台账】按单笔 budget=${budget_usd:.0f} 测深度，与总资金无关，仅用于横向比较盘口")
    print(" 【B 真实钱包回放】按 equity 的 35% 单票上限、现金耗尽自动跳过，才是可复现的收益")
    print("=" * 84)
    print(f" 【A 盘口探测台账】(未计总资金，非真实收益) | 累计扫描: {scans} 次 | 本次新结算: {settled_now} 笔 | 排序口径: $/天（正数优先）")
    print("-" * 84)
    print(
        f" 总记录笔数: {len(all_rows)} | 待结算(OPEN): {len(still_open)} | "
        f"UMA Proposed(未终审, 不计入胜率): {len(proposed)}"
    )
    print(f" 已结算(不含 Proposed): {len(settled_all)} 笔 (胜 {len(won)} / 负 {len(lost)} / 平 {len(tie)})")
    if settled_all:
        win_rate = len(won) / len(settled_all) * 100.0
        print(
            f" 探测台账胜率: {win_rate:.1f}% | 探测成交额: ${settled_fill_usd:.2f} | "
            f"已实现净利: 扣 bridge 前 ${realized_usd:+.2f} (¥{realized_usd*USD_TO_CNY:+.1f}) / "
            f"扣 {cost_per_roundtrip_pct:.2f}% 成本后 ${realized_after_cost:+.2f} (¥{realized_after_cost*USD_TO_CNY:+.1f})"
        )
    if lockup_stats:
        print(
            f" 历史已结算真实锁仓({int(lockup_stats['count'])}笔): "
            f"min={lockup_stats['min']:.2f}h / median={lockup_stats['median']:.2f}h / max={lockup_stats['max']:.2f}h"
        )
    print(f" 持仓中预期净利(市场概率口径): ${expected_open_mkt_usd:+.2f} (¥{expected_open_mkt_usd*USD_TO_CNY:+.1f})")
    v_cnt, v_total = count_verified_rows(all_rows)
    print(f" 验证覆盖: {v_cnt}/{v_total} 笔有 VERIFIED 记录")
    print(f" 可验证覆盖率(按 feeType): {summarize_verifiable_coverage_by_feetype(all_rows)}")
    if proposed:
        print(" [UMA Proposed 未终审单列，不计入已结算胜率]")
        for p in proposed:
            print(f"   #{p['id']:03d} [PROPOSED ] {p['question'][:50]} ({p['outcome']})")
    if all_rows:
        print("-" * 84)
        for x in all_rows[:15]:
            if x["realized_net_usd"] is not None:
                pnl_str = f"实赚 ${x['realized_net_usd']:+.2f}"
            else:
                mkt_ev = calc_market_expected_net_usd(x)
                pnl_str = f"市场预期 ${mkt_ev:+.2f}"
            print(f" #{x['id']:03d} [{x['status']:^9s}] {x['stage'][:12]:<12s} | 均价 ${x['vwap_ask']:.4f} | 探测 ${x['fill_usd']:.1f} | {pnl_str} | {x['question'][:40]} ({x['outcome']})")
    print("=" * 84)
    print_wallet_simulation(
        all_rows,
        initial_usd=budget_usd,
        max_pos_pct=0.35,
        cost_per_roundtrip_pct=cost_per_roundtrip_pct,
        verbose=False,
    )


def run_offline_replay(
    budget_usd: float = 140.0,
    cost_per_roundtrip_pct: float = DEFAULT_COST_PER_ROUNDTRIP_PCT,
) -> None:
    """
    --replay 离线回放入口：不联网、只读 paper_trades.db，重算真实钱包模拟与历史真实锁仓统计。
    """
    conn = init_db(readonly=True)
    conn.row_factory = sqlite3.Row
    all_rows = conn.execute("SELECT * FROM paper_trades ORDER BY id ASC").fetchall()
    conn.close()

    settled_all = [x for x in all_rows if x["status"] in ("WON", "LOST", "TIE_50_50")]
    lockup_stats = get_settled_lockup_stats(settled_all)

    print("=" * 84)
    print(" 离线真实钱包回放 (--replay | 零联网 | 只读 paper_trades.db)")
    print("=" * 84)
    if lockup_stats:
        print(
            f" 历史已结算真实锁仓({int(lockup_stats['count'])}笔): "
            f"min={lockup_stats['min']:.2f}h / median={lockup_stats['median']:.2f}h / max={lockup_stats['max']:.2f}h"
        )
    st = print_wallet_simulation(
        all_rows,
        initial_usd=budget_usd,
        max_pos_pct=0.35,
        cost_per_roundtrip_pct=cost_per_roundtrip_pct,
        verbose=True,
    )
    dec21_taken = [t for t in st["taken_log"] if t["day"] == "2026-12-21"]
    print(f" [验收摘要] 12-21 批次实开笔数: {len(dec21_taken)} 笔 | 在途占权益峰值: {st['peak_exposure_pct']:.2f}% (上限 {MAX_TOTAL_EXPOSURE_PCT*100:.0f}%)")
    v_cnt, v_total = count_verified_rows(all_rows)
    print(f" 验证覆盖: {v_cnt}/{v_total} 笔有 VERIFIED 记录")


def main() -> None:
    parser = argparse.ArgumentParser(description="Polymarket 铁规则尾盘扫货雷达 & 0资金模拟盘")
    parser.add_argument("--budget", type=float, default=140.0, help="单笔模拟本金(USDC)，默认 140 (~1000元)")
    parser.add_argument("--min-price", type=float, default=0.95, help="最低买价，默认 0.95")
    parser.add_argument("--max-ask", type=float, default=0.996, help="最高可接受卖价，默认 0.996")
    parser.add_argument("--max-hours", type=float, default=48.0, help="最多提前多少小时临期盘口，默认 48h")
    parser.add_argument("--min-depth", type=float, default=20.0, help="最低卖盘深度(USD)，默认 20")
    parser.add_argument("--min-roi", type=float, default=0.3, help="最低扣费净收益率(%%)，默认 0.3%%")
    parser.add_argument(
        "--cost-per-roundtrip",
        type=float,
        default=DEFAULT_COST_PER_ROUNDTRIP_PCT,
        help="单轮充提/桥接/滑点综合成本(%%)，默认 0.5%% (可由环境变量 COST_PER_ROUNDTRIP 覆盖)",
    )
    parser.add_argument(
        "--residual-risk-pct",
        type=float,
        default=RESIDUAL_RISK_PCT,
        help="残余风险闸门比例，默认 0.003 (0.3%%，可由环境变量 RESIDUAL_RISK_PCT 覆盖)",
    )
    parser.add_argument("--include-caution", action="store_true", help="同时展示需人工核对条款的盘口")
    parser.add_argument("--include-live", action="store_true", help="同时展示进行中的体育直播盘(仅观察)")
    parser.add_argument("--include-near", action="store_true", help="同时展示尚未到期的高概率临期盘(注意：本质是卖末日期权，有反转风险)")
    parser.add_argument("--record", action="store_true", help="将过审的「已结束铁规则尾盘」自动写入 0资金模拟盘")
    parser.add_argument("--settle", action="store_true", help="回查并结算模拟盘已出结果的订单")
    parser.add_argument("--replay", action="store_true", help="离线只读 paper_trades.db 重算真实钱包分仓复利回放（不联网）")
    parser.add_argument("--show-rules", action="store_true", help="打印每个盘口的结算规则摘要")
    parser.add_argument("--loop", type=int, default=0, help="循环挂机间隔秒数(如 600 表示每10分钟自动扫描+记账+结算)")
    args = parser.parse_args()

    if args.replay:
        run_offline_replay(budget_usd=args.budget, cost_per_roundtrip_pct=args.cost_per_roundtrip)
        return

    if args.loop > 0:
        print(f"启动 0资金尾盘模拟盘挂机模式：每 {args.loop} 秒自动扫描并核验结算（Ctrl+C 退出）...")
        while True:
            try:
                run_scan(
                    budget_usd=args.budget,
                    min_price=args.min_price,
                    max_ask=args.max_ask,
                    max_hours=args.max_hours,
                    min_depth_usd=args.min_depth,
                    min_net_roi_pct=args.min_roi,
                    residual_risk_pct=args.residual_risk_pct,
                    include_caution=args.include_caution,
                    include_live=args.include_live,
                    include_near=args.include_near,
                    record=True,
                    show_rules=args.show_rules,
                )
                settle_paper_trades(budget_usd=args.budget, cost_per_roundtrip_pct=args.cost_per_roundtrip)
            except KeyboardInterrupt:
                print("\n已手动停止挂机。")
                break
            except Exception as e:
                print(f"[警告] 本轮扫描异常: {e}")
            time.sleep(args.loop)
        return

    if args.settle and not args.record:
        settle_paper_trades(budget_usd=args.budget, cost_per_roundtrip_pct=args.cost_per_roundtrip)
        return

    run_scan(
        budget_usd=args.budget,
        min_price=args.min_price,
        max_ask=args.max_ask,
        max_hours=args.max_hours,
        min_depth_usd=args.min_depth,
        min_net_roi_pct=args.min_roi,
        residual_risk_pct=args.residual_risk_pct,
        include_caution=args.include_caution,
        include_live=args.include_live,
        include_near=args.include_near,
        record=args.record,
        show_rules=args.show_rules,
    )
    if args.settle:
        settle_paper_trades(budget_usd=args.budget, cost_per_roundtrip_pct=args.cost_per_roundtrip)


if __name__ == "__main__":
    main()
