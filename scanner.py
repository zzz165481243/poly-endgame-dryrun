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
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple

import requests

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")

GAMMA_API = "https://gamma-api.polymarket.com"
CLOB_API = "https://clob.polymarket.com"
USD_TO_CNY = 7.25

DB_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "paper_trades.db")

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


def init_db(db_path: str = DB_PATH) -> sqlite3.Connection:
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
            best_apr_pct REAL
        )
    """)
    conn.commit()
    return conn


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


def classify_safety(market: dict, event: dict) -> Tuple[str, List[str]]:
    """
    铁规则安全评级：
      - DANGER_TRAP: 存在 UMA 争议、政治/战争/言论、模糊主观条款
      - SAFE_OBJECTIVE: 明确客观数据源（体育官方比分、交易所喂价、气象、官方宏观数据）且无模糊措辞
      - CAUTION_VERIFY: 其他需人工逐字复核规则的盘口
    """
    reasons: List[str] = []
    uma_list = safe_json_loads(market.get("umaResolutionStatuses"), [])
    if any(str(s).lower() == "disputed" for s in uma_list):
        return "DANGER_TRAP", ["历史存在 UMA 争议(disputed)"]

    fee_type = str(market.get("feeType") or "").lower()
    if fee_type in DANGER_FEE_TYPES:
        return "DANGER_TRAP", [f"高危分类({fee_type})"]

    q = (market.get("question") or "").lower()
    desc = (market.get("description") or event.get("description") or "").lower()
    res_src = (market.get("resolutionSource") or event.get("resolutionSource") or "").lower()

    for kw in DANGER_KEYWORDS:
        if kw in q:
            return "DANGER_TRAP", [f"标题含高危政治/主观词({kw.strip()})"]

    for amb in AMBIGUOUS_RULE_WORDS:
        if amb in desc:
            reasons.append(f"条款含主观裁定词({amb})")

    if reasons:
        return "DANGER_TRAP", reasons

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
            true_dt = url_dt - timedelta(hours=2, minutes=30)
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
    rejected_stats = {"DANGER_TRAP": 0, "LIVE_IN_PLAY": 0, "NEAR_EXPIRY": 0, "CAUTION_VERIFY": 0}

    for c in candidates:
        tier, reasons = classify_safety(c["market"], c["event"])
        c["safety_tier"] = tier
        c["safety_reasons"] = reasons

        if tier == "DANGER_TRAP":
            rejected_stats["DANGER_TRAP"] += 1
            continue
        if c["stage"] == "LIVE_IN_PLAY" and not include_live:
            rejected_stats["LIVE_IN_PLAY"] += 1
            continue
        if c["stage"] == "NEAR_EXPIRY" and not include_near:
            rejected_stats["NEAR_EXPIRY"] += 1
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
        gross_profit_usd = sim["shares"] * 1.0 - sim["fill_usd"]
        taker_net_usd = gross_profit_usd - taker_fee_usd
        maker_net_usd = gross_profit_usd  # takerOnly=True 时 Maker 挂单 0 手续费

        taker_roi_pct = (taker_net_usd / sim["fill_usd"]) * 100.0
        maker_roi_pct = (maker_net_usd / sim["fill_usd"]) * 100.0
        if taker_roi_pct < min_net_roi_pct:
            continue

        # 保守锁仓时间估算：已结束/已过 endDate 至少按 24h UMA 结算期算；未到期按 剩余时间 + 24h
        h = c["hours_to_end"]
        if c["stage"] in ("ENDED_WAITING_SETTLE", "POST_END_DATE") or h is None or h <= 0:
            est_lockup_hours = 24.0
        else:
            est_lockup_hours = h + 24.0

        est_apr_pct = taker_roi_pct * (365.0 * 24.0 / est_lockup_hours)

        res_src = m.get("resolutionSource") or ev.get("resolutionSource") or "(见描述)"
        slug = ev.get("slug") or m.get("slug") or ""

        results.append({
            "market_id": str(m.get("id")),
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
            "vwap_ask": sim["vwap_ask"],
            "fill_usd": sim["fill_usd"],
            "shares": sim["shares"],
            "depth_below_cap_usd": sim["depth_below_cap_usd"],
            "fee_rate": fee_rate,
            "taker_fee_usd": taker_fee_usd,
            "taker_net_usd": taker_net_usd,
            "maker_net_usd": maker_net_usd,
            "taker_roi_pct": taker_roi_pct,
            "maker_roi_pct": maker_roi_pct,
            "est_lockup_hours": est_lockup_hours,
            "est_apr_pct": est_apr_pct,
            "volume24hr": float(m.get("volume24hr") or 0.0),
        })

    # 排序：优先已完赛/已过截止时间的铁规则，再按净年化 APR 排序
    stage_rank = {"ENDED_WAITING_SETTLE": 0, "POST_END_DATE": 1, "NEAR_EXPIRY": 2, "LIVE_IN_PLAY": 3}
    tier_rank = {"SAFE_OBJECTIVE": 0, "CAUTION_VERIFY": 1}
    results.sort(key=lambda x: (tier_rank.get(x["safety_tier"], 9), stage_rank.get(x["stage"], 9), -x["est_apr_pct"]))

    # 打印扫描摘要
    now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    print("=" * 84)
    print(f" Polymarket 铁规则尾盘扫货雷达 | {now_str} | 模拟本金: ${budget_usd:.0f} (约 ¥{budget_usd*USD_TO_CNY:.0f})")
    print("=" * 84)
    print(
        f" 扫描活跃盘口: {total_scanned} | 价格带初筛: {len(candidates)} | "
        f"拦截雷区: {rejected_stats['DANGER_TRAP']} | 拦截直播盘: {rejected_stats['LIVE_IN_PLAY']} | "
        f"跳过未到期盘: {rejected_stats['NEAR_EXPIRY']} | CLOB 实盘过审: {len(results)}"
    )
    print("-" * 84)

    if not results:
        print(" 当前时刻暂无满足「铁规则 + 真实卖盘深度 + 扣费正收益」的尾盘机会（正常现象，说明风控生效）。")
    else:
        for i, r in enumerate(results, 1):
            stage_cn = {
                "ENDED_WAITING_SETTLE": "[已完赛待结算]",
                "POST_END_DATE": "[已过截止时间]",
                "NEAR_EXPIRY": f"[距截止 {r['hours_to_end']:.1f}h]" if r["hours_to_end"] is not None else "[临期]",
                "LIVE_IN_PLAY": f"[直播中 {r['period']} {r['score']}]",
            }.get(r["stage"], r["stage"])

            tier_cn = "铁规则" if r["safety_tier"] == "SAFE_OBJECTIVE" else "需核对"
            print(f"{i:2d}. [{tier_cn}] {stage_cn} {r['question']}")
            print(f"    买入方向: 【{r['outcome']}】 | 卖一: ${r['best_ask']:.4f} | 吃单均价(VWAP): ${r['vwap_ask']:.4f} | 买一: ${r['best_bid']:.4f}")
            print(
                f"    可吃深度(≤${max_ask}): ${r['depth_below_cap_usd']:,.1f} | "
                f"实盘投入: ${r['fill_usd']:.1f} → Taker净赚: +${r['taker_net_usd']:.2f} (¥{r['taker_net_usd']*USD_TO_CNY:.1f}, +{r['taker_roi_pct']:.2f}%) | "
                f"Maker 0费: +${r['maker_net_usd']:.2f} (+{r['maker_roi_pct']:.2f}%)"
            )
            print(
                f"    手续费率: {r['fee_rate']*100:.1f}% (Taker扣 ${r['taker_fee_usd']:.3f}) | "
                f"保守锁仓: {r['est_lockup_hours']:.0f}h | 折算年化: {r['est_apr_pct']:.1f}% | 24h成交: ${r['volume24hr']:,.0f}"
            )
            print(f"    官方结算源: {r['resolution_source']}")
            if r["url"]:
                print(f"    盘口链接: {r['url']}")
            if show_rules and r["description"]:
                snippet = r["description"].replace("\n", " ")[:220]
                print(f"    规则摘要: {snippet}...")
            print()

    # 写日志 & 可选记录模拟盘
    conn = init_db()
    best_apr = results[0]["est_apr_pct"] if results else 0.0
    conn.execute(
        "INSERT INTO scan_logs (scanned_at, markets_scanned, raw_candidates, safe_passed, best_apr_pct) VALUES (?, ?, ?, ?, ?)",
        (utc_now().isoformat(), total_scanned, len(candidates), len(results), best_apr),
    )

    recorded_cnt = 0
    if record:
        for r in results:
            if r["safety_tier"] != "SAFE_OBJECTIVE":
                continue
            # 模拟盘默认只记录「已完赛/已过截止时间」的真正确定性尾盘，避免混入未到期赌盘
            if r["stage"] not in ("ENDED_WAITING_SETTLE", "POST_END_DATE"):
                continue
            try:
                conn.execute("""
                    INSERT OR IGNORE INTO paper_trades (
                        created_at, market_id, condition_id, token_id, slug, question, outcome,
                        safety_tier, stage, resolution_source, end_date,
                        budget_usd, fill_usd, shares, best_ask, vwap_ask, fee_rate,
                        taker_fee_usd, expected_net_usd, est_lockup_hours, est_apr_pct, status
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'OPEN')
                """, (
                    utc_now().isoformat(), r["market_id"], r["condition_id"], r["token_id"], r["slug"],
                    r["question"], r["outcome"], r["safety_tier"], r["stage"], r["resolution_source"],
                    r["end_date"], budget_usd, r["fill_usd"], r["shares"], r["best_ask"], r["vwap_ask"],
                    r["fee_rate"], r["taker_fee_usd"], r["taker_net_usd"], r["est_lockup_hours"],
                    r["est_apr_pct"],
                ))
                if conn.total_changes:
                    recorded_cnt += 1
            except Exception:
                pass
    conn.commit()
    conn.close()

    if record:
        print(f" [模拟盘] 已将最新铁规则机会入库至 {DB_PATH}（新增/去重检查完成）。")
    return results


def print_wallet_simulation(all_rows: List[sqlite3.Row], initial_usd: float = 140.0, max_pos_pct: float = 0.35) -> None:
    """
    按严格时间顺序回放真实小资金钱包（初始 initial_usd，单笔限仓 max_pos_pct，
    买入实扣现金，结算回款后再复投，没现金自动跳过）。
    """
    if not all_rows:
        return

    events: List[Tuple[str, int, str, sqlite3.Row]] = []
    for r in all_rows:
        events.append((r["created_at"], 1, "OPEN", r))
        if r["settled_at"]:
            # 同一时间戳优先结算回款（priority 0）再开新仓（priority 1）
            events.append((r["settled_at"], 0, "SETTLE", r))
    events.sort(key=lambda x: (x[0], x[1], x[3]["id"]))

    cash = initial_usd
    positions: Dict[int, Dict[str, Any]] = {}
    taken_cnt = 0
    skipped_cnt = 0
    realized_pnl = 0.0
    settled_won = 0
    settled_lost = 0

    for _, _, kind, r in events:
        rid = r["id"]
        if kind == "OPEN":
            equity = cash + sum(p["cost"] for p in positions.values())
            max_pos = equity * max_pos_pct
            avail = min(cash, max_pos, float(r["fill_usd"]))
            if avail >= 10.0 and float(r["fill_usd"]) > 0:
                ratio = avail / float(r["fill_usd"])
                exp_net = float(r["expected_net_usd"] or 0.0) * ratio
                cash -= avail
                positions[rid] = {"cost": avail, "ratio": ratio, "exp_net": exp_net}
                taken_cnt += 1
            else:
                skipped_cnt += 1
        elif kind == "SETTLE" and rid in positions:
            pos = positions.pop(rid)
            real_net = float(r["realized_net_usd"] or 0.0) * pos["ratio"]
            cash += pos["cost"] + real_net
            realized_pnl += real_net
            if r["status"] == "WON":
                settled_won += 1
            elif r["status"] in ("LOST", "TIE_50_50"):
                settled_lost += 1

    locked_cost = sum(p["cost"] for p in positions.values())
    open_exp = sum(p["exp_net"] for p in positions.values())
    realized_equity = initial_usd + realized_pnl
    projected_equity = realized_equity + open_exp
    realized_pct = (realized_pnl / initial_usd) * 100.0 if initial_usd > 0 else 0.0
    projected_pct = ((realized_pnl + open_exp) / initial_usd) * 100.0 if initial_usd > 0 else 0.0

    print(f" 【真实钱包分仓复利回放】初始本金: ${initial_usd:.2f} (¥{initial_usd*USD_TO_CNY:.1f}) | 单笔限仓: {max_pos_pct*100:.0f}%")
    print(
        f"   已落袋净值: ${realized_equity:.2f} (¥{realized_equity*USD_TO_CNY:.1f}, {realized_pct:+.2f}%) | "
        f"可用现金: ${cash:.2f} | 在途持仓({len(positions)}笔): ${locked_cost:.2f}"
    )
    print(
        f"   在途预期浮盈: +${open_exp:.2f} (¥{open_exp*USD_TO_CNY:.1f}) → "
        f"预期结算后余额: ${projected_equity:.2f} (¥{projected_equity*USD_TO_CNY:.1f}, {projected_pct:+.2f}%)"
    )
    print(
        f"   钱包实买: {taken_cnt} 笔 (已结算 {settled_won}胜/{settled_lost}负) | 现金用尽跳过: {skipped_cnt} 笔"
    )
    print("=" * 84)


def settle_paper_trades(budget_usd: float = 140.0) -> None:
    """
    自动回查 paper_trades.db 中所有 OPEN 状态的模拟单，核验真实官方结算结果。
    """
    conn = init_db()
    conn.row_factory = sqlite3.Row
    open_rows = conn.execute("SELECT * FROM paper_trades WHERE status = 'OPEN'").fetchall()

    settled_now = 0
    for row in open_rows:
        try:
            r = requests.get(f"{GAMMA_API}/markets/{row['market_id']}", timeout=12)
            if r.status_code != 200:
                continue
            m = r.json()
        except Exception:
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

    conn.commit()

    # 输出模拟盘总成绩单
    all_rows = conn.execute("SELECT * FROM paper_trades ORDER BY id DESC").fetchall()
    scans = conn.execute("SELECT COUNT(*) AS cnt FROM scan_logs").fetchone()["cnt"]
    conn.close()

    won = [x for x in all_rows if x["status"] == "WON"]
    lost = [x for x in all_rows if x["status"] == "LOST"]
    tie = [x for x in all_rows if x["status"] == "TIE_50_50"]
    still_open = [x for x in all_rows if x["status"] == "OPEN"]
    settled_all = won + lost + tie

    realized_usd = sum(x["realized_net_usd"] or 0.0 for x in settled_all)
    expected_open_usd = sum(x["expected_net_usd"] or 0.0 for x in still_open)

    print("=" * 84)
    print(f" 0资金尾盘模拟盘成绩单 | 累计扫描: {scans} 次 | 本次新结算: {settled_now} 笔")
    print("=" * 84)
    print(f" 总记录笔数: {len(all_rows)} | 待结算(OPEN): {len(still_open)} | 已结算: {len(settled_all)} (胜 {len(won)} / 负 {len(lost)} / 平 {len(tie)})")
    if settled_all:
        win_rate = len(won) / len(settled_all) * 100.0
        print(f" 真实胜率: {win_rate:.1f}% | 已实现净利: ${realized_usd:+.2f} (¥{realized_usd*USD_TO_CNY:+.1f})")
    print(f" 持仓中预期净利: +${expected_open_usd:.2f} (¥{expected_open_usd*USD_TO_CNY:.1f})")
    if all_rows:
        print("-" * 84)
        for x in all_rows[:15]:
            pnl_str = f"实赚 ${x['realized_net_usd']:+.2f}" if x["realized_net_usd"] is not None else f"预期 +${x['expected_net_usd']:.2f}"
            print(f" #{x['id']:03d} [{x['status']:^9s}] {x['stage'][:12]:<12s} | 均价 ${x['vwap_ask']:.4f} | 投入 ${x['fill_usd']:.1f} | {pnl_str} | {x['question'][:42]} ({x['outcome']})")
    print("=" * 84)
    print_wallet_simulation(all_rows, initial_usd=budget_usd, max_pos_pct=0.35)


def main() -> None:
    parser = argparse.ArgumentParser(description="Polymarket 铁规则尾盘扫货雷达 & 0资金模拟盘")
    parser.add_argument("--budget", type=float, default=140.0, help="单笔模拟本金(USDC)，默认 140 (~1000元)")
    parser.add_argument("--min-price", type=float, default=0.95, help="最低买价，默认 0.95")
    parser.add_argument("--max-ask", type=float, default=0.996, help="最高可接受卖价，默认 0.996")
    parser.add_argument("--max-hours", type=float, default=48.0, help="最多提前多少小时临期盘口，默认 48h")
    parser.add_argument("--min-depth", type=float, default=20.0, help="最低卖盘深度(USD)，默认 20")
    parser.add_argument("--min-roi", type=float, default=0.3, help="最低扣费净收益率(%%)，默认 0.3%%")
    parser.add_argument("--include-caution", action="store_true", help="同时展示需人工核对条款的盘口")
    parser.add_argument("--include-live", action="store_true", help="同时展示进行中的体育直播盘(仅观察)")
    parser.add_argument("--include-near", action="store_true", help="同时展示尚未到期的高概率临期盘(注意：本质是卖末日期权，有反转风险)")
    parser.add_argument("--record", action="store_true", help="将过审的「已结束铁规则尾盘」自动写入 0资金模拟盘")
    parser.add_argument("--settle", action="store_true", help="回查并结算模拟盘已出结果的订单")
    parser.add_argument("--show-rules", action="store_true", help="打印每个盘口的结算规则摘要")
    parser.add_argument("--loop", type=int, default=0, help="循环挂机间隔秒数(如 600 表示每10分钟自动扫描+记账+结算)")
    args = parser.parse_args()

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
                    include_caution=args.include_caution,
                    include_live=args.include_live,
                    include_near=args.include_near,
                    record=True,
                    show_rules=args.show_rules,
                )
                settle_paper_trades(budget_usd=args.budget)
            except KeyboardInterrupt:
                print("\n已手动停止挂机。")
                break
            except Exception as e:
                print(f"[警告] 本轮扫描异常: {e}")
            time.sleep(args.loop)
        return

    if args.settle and not args.record:
        settle_paper_trades(budget_usd=args.budget)
        return

    run_scan(
        budget_usd=args.budget,
        min_price=args.min_price,
        max_ask=args.max_ask,
        max_hours=args.max_hours,
        min_depth_usd=args.min_depth,
        min_net_roi_pct=args.min_roi,
        include_caution=args.include_caution,
        include_live=args.include_live,
        include_near=args.include_near,
        record=args.record,
        show_rules=args.show_rules,
    )
    if args.settle:
        settle_paper_trades(budget_usd=args.budget)


if __name__ == "__main__":
    main()
