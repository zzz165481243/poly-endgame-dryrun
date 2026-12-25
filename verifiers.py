#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
独立事实核验层 (Independent Outcome Verifiers)
==============================================
严禁使用 Polymarket 市场价格（outcomePrices / mid / CLOB）或 umaResolutionStatus=='resolved' 作为验证依据。
严格 fail-closed：任何网络超时、模板无法解析、赛事未完赛、数据缺失或边界模糊一律返回
PENDING / UNSUPPORTED / REFUTED，绝不伪造 VERIFIED。

第一批支持三个独立外部数据源验证器：
  1. sports (feeType 以 sports 开头): 通过 ESPN 公开 scoreboard / summary boxscore API 核验已完赛结果与球员统计
  2. weather (weather_fees): 通过 aviationweather.gov METAR 原始观测报文核验当日实测最高温
  3. portwatch (resolutionSource 含 portwatch.imf.org): 通过 IMF PortWatch ArcGIS REST API 核验航运咽喉周度/单日过闸船数
其余类型（含 economics_fees 中的 Fear&Greed、失业率等）统一返回 UNSUPPORTED。
"""

from __future__ import annotations

import json
import re
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import parse_qs, urlparse

import requests

REQUEST_TIMEOUT_SEC = 8.0
CACHE_TTL_SEC = 600.0  # 10 分钟缓存
MAX_PLAYER_PROP_SUMMARIES = 6  # 无事件队名提示时，球员盘最多拉取 6 场 summary

ESPN_BASE = "https://site.api.espn.com/apis/site/v2/sports"
PORTWATCH_QUERY_URL = (
    "https://services9.arcgis.com/weJ1QsnbMYJlCHdG/arcgis/rest/services/"
    "Daily_Chokepoints_Data/FeatureServer/0/query"
)

# PortWatch 咽喉名称别名 -> IMF Daily_Chokepoints_Data 的 portname 精确值
PORTWATCH_CHOKEPOINT_MAP: Dict[str, str] = {
    "strait of hormuz": "Strait of Hormuz",
    "hormuz": "Strait of Hormuz",
    "panama canal": "Panama Canal",
    "suez canal": "Suez Canal",
    "bab el-mandeb": "Bab el-Mandeb Strait",
    "bab el mandeb": "Bab el-Mandeb Strait",
    "strait of malacca": "Malacca Strait",
    "malacca strait": "Malacca Strait",
    "bosporus strait": "Bosporus Strait",
    "gibraltar strait": "Gibraltar Strait",
    "dover strait": "Dover Strait",
    "cape of good hope": "Cape of Good Hope",
}

# 仅支持明确对应 ESPN 公开箱分接口的体育域名/系列
ESPN_LEAGUE_MAP: Dict[str, Tuple[str, str]] = {
    "nba.com": ("basketball", "nba"),
    "wnba.com": ("basketball", "wnba"),
    "nfl.com": ("football", "nfl"),
    "nhl.com": ("hockey", "nhl"),
    "mlb.com": ("baseball", "mlb"),
}

ESPN_SERIES_MAP: Dict[str, Tuple[str, str]] = {
    "nba": ("basketball", "nba"),
    "wnba": ("basketball", "wnba"),
    "nfl": ("football", "nfl"),
    "nhl": ("hockey", "nhl"),
    "mlb": ("baseball", "mlb"),
    "cfb": ("football", "college-football"),
    "ncaaf": ("football", "college-football"),
    "cbb": ("basketball", "mens-college-basketball"),
    "ncaab": ("basketball", "mens-college-basketball"),
    "wbb": ("basketball", "womens-college-basketball"),
}

# 球员技术统计字段映射（Polymarket 常见题干关键词 -> ESPN boxscore labels）
PLAYER_STAT_ALIASES: Dict[str, Tuple[str, ...]] = {
    "points": ("PTS",),
    "pts": ("PTS",),
    "rebounds": ("REB",),
    "reb": ("REB",),
    "assists": ("AST",),
    "ast": ("AST",),
    "steals": ("STL",),
    "stl": ("STL",),
    "blocks": ("BLK",),
    "blk": ("BLK",),
    "turnovers": ("TO",),
    "threes": ("3PT",),
    "3-pointers": ("3PT",),
    "3pt": ("3PT",),
    "three pointers": ("3PT",),
}

# 进程内缓存: (market_id, outcome) -> (expire_ts, VerifyResult)
_VERIFY_CACHE: Dict[Tuple[str, str], Tuple[float, "VerifyResult"]] = {}
# ESPN JSON 短缓存 (10 分钟)，避免同轮扫描反复拉同一日 scoreboard / summary
_ESPN_JSON_CACHE: Dict[str, Tuple[float, Optional[dict]]] = {}


def _fetch_espn_json(url: str) -> Optional[dict]:
    now_ts = time.time()
    cached = _ESPN_JSON_CACHE.get(url)
    if cached and cached[0] > now_ts:
        return cached[1]
    r = requests.get(url, timeout=REQUEST_TIMEOUT_SEC)
    data = r.json() if r.status_code == 200 else None
    _ESPN_JSON_CACHE[url] = (now_ts + CACHE_TTL_SEC, data)
    return data


@dataclass
class VerifyResult:
    status: str       # VERIFIED | REFUTED | PENDING | UNSUPPORTED
    source: str       # 独立外部核验数据源说明或 URL
    evidence: str     # 具体实测数据与阈值比对证据
    checked_at: str   # UTC ISO8601 时间戳


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _utc_iso() -> str:
    return _utc_now().isoformat()


def _parse_iso(ts: Optional[str]) -> Optional[datetime]:
    if not ts:
        return None
    try:
        return datetime.fromisoformat(str(ts).replace("Z", "+00:00"))
    except Exception:
        return None


def _safe_json_loads(raw: Any, default: Any) -> Any:
    if raw is None:
        return default
    if isinstance(raw, (list, dict)):
        return raw
    try:
        return json.loads(raw)
    except Exception:
        return default


def _norm_text(s: str) -> str:
    return re.sub(r"[^a-z0-9]+", " ", (s or "").lower()).strip()


def clear_cache() -> None:
    _VERIFY_CACHE.clear()
    _ESPN_JSON_CACHE.clear()


# ======================================================================
# 严格阈值解析器（解析不出返回 None -> UNSUPPORTED）
# ======================================================================
def parse_threshold(question: str) -> Optional[Dict[str, Any]]:
    """
    严格正则解析盘口问题中的数值阈值与比较逻辑；解析不出返回 None。
    支持：
      - `O/U 7.5` -> kind='ou', op='gt', threshold=7.5 (x > 7.5 为 YES/Over)
      - `between A% and B%` / `between A°F and B°F` / `between A and B` -> kind='between', low=A, high=B (A <= x <= B)
      - `N+ ships` -> kind='ships_gte', op='gte', threshold=N (x >= N)
      - `highest temperature ... exceed X` -> kind='temp_exceed', op='gt', threshold=X (x > X)
      - `highest temperature ... between A°F and B°F` -> kind='temp_between', low=A, high=B
      - `highest temperature ... be X°C/°F or higher/lower` / `be X°C/°F` -> kind='temp_cmp'
      - `Spread: Team (-X.5)` -> kind='spread', team=..., line=-X.5
    """
    q = (question or "").strip()
    if not q:
        return None

    # 1. highest temperature ... exceed X
    m = re.search(
        r"highest\s+temperature\b.*?\bexceed\s+(-?\d+(?:\.\d+)?)\s*°?\s*([FC])?\b",
        q,
        re.IGNORECASE,
    )
    if m:
        return {
            "kind": "temp_exceed",
            "op": "gt",
            "threshold": float(m.group(1)),
            "unit": (m.group(2) or "").upper() or None,
        }

    # 2. highest temperature ... between A and B (含 °F / °C)
    m = re.search(
        r"highest\s+temperature\b.*?\bbetween\s+(-?\d+(?:\.\d+)?)\s*°?\s*([FC])?\s+and\s+(-?\d+(?:\.\d+)?)\s*°?\s*([FC])?",
        q,
        re.IGNORECASE,
    )
    if m:
        unit = (m.group(2) or m.group(4) or "").upper() or None
        return {
            "kind": "temp_between",
            "op": "between",
            "low": float(m.group(1)),
            "high": float(m.group(3)),
            "unit": unit,
        }

    # 3. highest temperature ... be X°C/°F or higher/below
    m = re.search(
        r"highest\s+temperature\b.*?\bbe\s+(-?\d+(?:\.\d+)?)\s*°\s*([FC])\s+or\s+(higher|above|lower|below)\b",
        q,
        re.IGNORECASE,
    )
    if m:
        direction = m.group(3).lower()
        return {
            "kind": "temp_cmp",
            "op": "gte" if direction in ("higher", "above") else "lte",
            "threshold": float(m.group(1)),
            "unit": m.group(2).upper(),
        }

    # 4. highest temperature ... be X°C / X°F (exact integer bucket)
    m = re.search(
        r"highest\s+temperature\b.*?\bbe\s+(-?\d+(?:\.\d+)?)\s*°\s*([FC])\b",
        q,
        re.IGNORECASE,
    )
    if m:
        return {
            "kind": "temp_exact",
            "op": "eq",
            "threshold": float(m.group(1)),
            "unit": m.group(2).upper(),
        }

    # 5. O/U 7.5（体育总分 / 球员数据）
    m = re.search(r"\bO/U\s+(\d+(?:\.\d+)?)\b", q, re.IGNORECASE)
    if m:
        return {
            "kind": "ou",
            "op": "gt",
            "threshold": float(m.group(1)),
        }

    # 6. between A% and B%（通用区间，支持 %）
    m = re.search(
        r"\bbetween\s+(-?\d+(?:,\d{3})*(?:\.\d+)?)\s*(%?)\s+and\s+(-?\d+(?:,\d{3})*(?:\.\d+)?)\s*(%?)",
        q,
        re.IGNORECASE,
    )
    if m:
        return {
            "kind": "between",
            "op": "between",
            "low": float(m.group(1).replace(",", "")),
            "high": float(m.group(3).replace(",", "")),
            "unit": "%" if (m.group(2) == "%" or m.group(4) == "%") else None,
        }

    # 7. N+ ships
    m = re.search(r"\b(\d+(?:,\d{3})*(?:\.\d+)?)\+\s*ships?\b", q, re.IGNORECASE)
    if m:
        return {
            "kind": "ships_gte",
            "op": "gte",
            "threshold": float(m.group(1).replace(",", "")),
        }

    # 8. Spread: Team (-X.5)
    m = re.search(r"^\s*Spread:\s*(.+?)\s*\(([+-]?\d+(?:\.\d+)?)\)\s*$", q, re.IGNORECASE)
    if m:
        return {
            "kind": "spread",
            "op": "spread",
            "team": m.group(1).strip(),
            "line": float(m.group(2)),
        }

    return None


def _eval_boolean_outcome(yes_holds: bool, outcome: str) -> Optional[bool]:
    """
    将事件命题是否成立（yes_holds）映射为给定 outcome（Yes/No/Over/Under）是否获胜。
    无法识别 outcome 时返回 None（fail-closed）。
    """
    o = (outcome or "").strip().lower()
    if o in ("yes", "over"):
        return yes_holds
    if o in ("no", "under"):
        return not yes_holds
    return None


# ======================================================================
# 1. Weather Verifier (aviationweather.gov METAR)
# ======================================================================
def _parse_metar_temp_c(line: str) -> Optional[float]:
    """
    从单条 METAR/SPECI 报文中提取气温 (°C)：
    优先解析 RMK 高精度温度组 T[01]ddd (十分之一摄氏度)，若无则回退标准整数温度组 M?dd/M?dd。
    """
    m_rmk = re.search(r"\bT([01])(\d{3})(?:[01]\d{3})?\b", line)
    if m_rmk:
        sign = -1.0 if m_rmk.group(1) == "1" else 1.0
        return sign * (int(m_rmk.group(2)) / 10.0)

    m_std = re.search(r"\s(M?)(\d{2})/(M?)(\d{2})\s", f" {line} ")
    if m_std:
        sign = -1.0 if m_std.group(1) == "M" else 1.0
        return sign * float(int(m_std.group(2)))
    return None


def _parse_metar_obs_utc(line: str, ref_end_utc: datetime) -> Optional[datetime]:
    """
    从 METAR 报文头部的 DDHHMMZ 提取观测 UTC 时间（基于 ref_end_utc 反推年月）。
    """
    m = re.search(r"\b(\d{2})(\d{2})(\d{2})Z\b", line)
    if not m:
        return None
    day, hour, minute = int(m.group(1)), int(m.group(2)), int(m.group(3))
    if not (1 <= day <= 31 and 0 <= hour <= 23 and 0 <= minute <= 59):
        return None

    # 匹配与 ref_end_utc 最接近且不超过 ref_end_utc + 1 天的日期
    for delta_days in range(-5, 3):
        cand_date = (ref_end_utc + timedelta(days=delta_days)).date()
        if cand_date.day == day:
            return datetime(cand_date.year, cand_date.month, cand_date.day, hour, minute, tzinfo=timezone.utc)
    return None


def _verify_weather(market: dict, event: dict, outcome: str) -> VerifyResult:
    checked = _utc_iso()
    question = market.get("question") or ""
    parsed = parse_threshold(question)
    if not parsed or not parsed["kind"].startswith("temp_"):
        return VerifyResult("UNSUPPORTED", "weather:parser", f"无法解析气象阈值: {question[:80]}", checked)

    res_src = str(market.get("resolutionSource") or event.get("resolutionSource") or "").strip()
    if "aviationweather.gov" not in res_src.lower():
        return VerifyResult("UNSUPPORTED", res_src or "weather:no-source", "非 aviationweather.gov METAR 数据源", checked)

    u = urlparse(res_src)
    qs = parse_qs(u.query)
    station_ids = (qs.get("ids") or [""])[0].strip().upper()
    date_str = (qs.get("date") or [""])[0].strip()
    if not station_ids:
        return VerifyResult("UNSUPPORTED", res_src, "URL 缺少 METAR 站点参数 ids=", checked)

    url_dt = _parse_iso(date_str)
    if not url_dt:
        return VerifyResult("UNSUPPORTED", res_src, "URL 缺少有效 UTC date= 参数，无法确定当地日界", checked)

    # Polymarket METAR 链接 date= 为当地午夜 + 3h；当地整日窗口为 [url_dt - 27h, url_dt - 3h]
    local_day_start = url_dt - timedelta(hours=27)
    local_day_end = url_dt - timedelta(hours=3)
    now = _utc_now()
    if now < local_day_end + timedelta(minutes=5):
        return VerifyResult(
            "PENDING",
            res_src,
            f"当地气象日尚未完全结束(结束于 {local_day_end.strftime('%Y-%m-%d %H:%MZ')})",
            checked,
        )

    params = {"ids": station_ids, "format": "raw", "date": date_str, "hours": "30"}
    resp = requests.get("https://aviationweather.gov/api/data/metar", params=params, timeout=REQUEST_TIMEOUT_SEC)
    if resp.status_code != 200:
        return VerifyResult("PENDING", res_src, f"METAR HTTP {resp.status_code}", checked)

    temps_c: List[float] = []
    for raw_line in resp.text.splitlines():
        line = raw_line.strip()
        if not line or station_ids not in line:
            continue
        obs_dt = _parse_metar_obs_utc(line, url_dt)
        if obs_dt is None:
            continue
        if local_day_start <= obs_dt < local_day_end:
            tc = _parse_metar_temp_c(line)
            if tc is not None:
                temps_c.append(tc)

    if len(temps_c) < 16:
        return VerifyResult(
            "PENDING",
            res_src,
            f"当日窗口内 METAR 有效小时报文不足({len(temps_c)}条 < 16)，fail-closed 拒绝放行",
            checked,
        )

    max_c = max(temps_c)
    unit = parsed.get("unit") or ("F" if "°f" in question.lower() else "C")
    max_val = (max_c * 9.0 / 5.0 + 32.0) if unit == "F" else max_c
    rounded_val = round(max_val)

    # 边界保护：仅当实测值距最近半度分界（或阈值边界）< 0.06 时判 PENDING，避免误杀明确整数值
    margin = 0.06
    nearest_half_dist = abs((max_val - 0.5) - round(max_val - 0.5))
    kind = parsed["kind"]
    yes_holds: Optional[bool] = None

    if kind == "temp_exceed":
        thr = parsed["threshold"]
        if abs(max_val - thr) < margin:
            return VerifyResult("PENDING", res_src, f"实测最高温 {max_val:.2f}°{unit} 距阈值 {thr}°{unit} < {margin}", checked)
        yes_holds = max_val > thr
    elif kind == "temp_between":
        lo, hi = parsed["low"], parsed["high"]
        if nearest_half_dist < margin and (abs(max_val - (lo - 0.5)) < margin or abs(max_val - (hi + 0.5)) < margin):
            return VerifyResult("PENDING", res_src, f"实测最高温 {max_val:.2f}°{unit} 紧贴区间 [{lo},{hi}]°{unit} 半度分界(<{margin})", checked)
        yes_holds = (lo <= rounded_val <= hi)
    elif kind == "temp_cmp":
        thr = parsed["threshold"]
        op = parsed["op"]
        boundary = (thr - 0.5) if op == "gte" else (thr + 0.5)
        if abs(max_val - boundary) < margin:
            return VerifyResult("PENDING", res_src, f"实测最高温 {max_val:.2f}°{unit} 紧贴半度分界 {boundary}°{unit}(<{margin})", checked)
        yes_holds = (rounded_val >= thr) if op == "gte" else (rounded_val <= thr)
    elif kind == "temp_exact":
        thr = parsed["threshold"]
        if nearest_half_dist < margin and (abs(max_val - (thr - 0.5)) < margin or abs(max_val - (thr + 0.5)) < margin):
            return VerifyResult("PENDING", res_src, f"实测最高温 {max_val:.2f}°{unit} 紧贴整数档 {thr}°{unit} 半度分界(<{margin})", checked)
        yes_holds = (rounded_val == round(thr))

    if yes_holds is None:
        return VerifyResult("UNSUPPORTED", res_src, f"不支持的气象比较模板: {kind}", checked)

    outcome_wins = _eval_boolean_outcome(yes_holds, outcome)
    if outcome_wins is None:
        return VerifyResult("UNSUPPORTED", res_src, f"无法映射气象选项: {outcome}", checked)

    status = "VERIFIED" if outcome_wins else "REFUTED"
    evidence = (
        f"METAR {station_ids} ({len(temps_c)} obs): max={max_c:.1f}°C ({max_val:.1f}°{unit}, "
        f"rounded={rounded_val}°{unit}) vs {parsed} -> outcome={outcome} {'WIN' if outcome_wins else 'LOSE'}"
    )
    return VerifyResult(status, res_src, evidence, checked)


# ======================================================================
# 2. Sports Verifier (ESPN Public Scoreboard & Summary Boxscore)
# ======================================================================
def _resolve_espn_league(market: dict, event: dict) -> Optional[Tuple[str, str]]:
    res_src = str(market.get("resolutionSource") or event.get("resolutionSource") or "").lower()
    series = str(event.get("seriesSlug") or "").lower()
    q = str(market.get("question") or "").lower()

    if "ncaa.com" in res_src:
        if "(w)" in q or "women" in series or "wbb" in series:
            return ("basketball", "womens-college-basketball")
        if "cfb" in series or "football" in series:
            return ("football", "college-football")
        return ("basketball", "mens-college-basketball")

    for dom, pair in ESPN_LEAGUE_MAP.items():
        if dom in res_src:
            return pair

    for prefix, pair in ESPN_SERIES_MAP.items():
        if series.startswith(prefix):
            if prefix == "cbb" and "(w)" in q:
                return ("basketball", "womens-college-basketball")
            return pair

    return None


def _espn_scoreboard_url(sport: str, league: str, yyyymmdd: str) -> str:
    extra = ""
    if league in ("mens-college-basketball", "womens-college-basketball"):
        extra = "&groups=50&limit=300"
    elif league == "college-football":
        extra = "&groups=80&limit=300"
    return f"{ESPN_BASE}/{sport}/{league}/scoreboard?dates={yyyymmdd}{extra}"


def _candidate_espn_dates(market: dict, event: dict) -> List[str]:
    """
    推断 ESPN scoreboard 查询日期（YYYYMMDD，取目标日期前后 1 天覆盖时区偏移）。
    """
    dates: List[str] = []
    ev_date = event.get("eventDate")
    if ev_date and re.match(r"^\d{4}-\d{2}-\d{2}", str(ev_date)):
        base_dt = datetime.strptime(str(ev_date)[:10], "%Y-%m-%d")
    else:
        dt = _parse_iso(event.get("startTime") or market.get("gameStartTime") or market.get("endDate"))
        base_dt = dt.replace(tzinfo=None) if dt else _utc_now().replace(tzinfo=None)

    for offset in (0, -1, 1):
        d = (base_dt + timedelta(days=offset)).strftime("%Y%m%d")
        if d not in dates:
            dates.append(d)
    return dates


def _team_matches(target: str, competitor: dict) -> bool:
    t = _norm_text(target)
    if not t:
        return False
    team = competitor.get("team") or {}
    cands = [
        _norm_text(team.get("displayName", "")),
        _norm_text(team.get("shortDisplayName", "")),
        _norm_text(team.get("name", "")),
        _norm_text(team.get("location", "")),
        _norm_text(team.get("abbreviation", "")),
    ]
    for c in cands:
        if not c:
            continue
        if t == c or (len(t) >= 4 and (t in c or c in t)):
            return True
    return False


def _find_espn_event_by_teams(
    espn_events: List[dict], team_a: str, team_b: Optional[str] = None
) -> Optional[dict]:
    for ev in espn_events:
        comps = (ev.get("competitions") or [{}])[0].get("competitors") or []
        if len(comps) < 2:
            continue
        if team_b:
            m00 = _team_matches(team_a, comps[0]) and _team_matches(team_b, comps[1])
            m01 = _team_matches(team_a, comps[1]) and _team_matches(team_b, comps[0])
            if m00 or m01:
                return ev
        else:
            if any(_team_matches(team_a, c) for c in comps):
                return ev
    return None


def _parse_espn_stat_number(raw: str, label: str) -> Optional[float]:
    s = str(raw or "").strip()
    if not s or s == "--":
        return None
    if label == "3PT" and "-" in s:
        s = s.split("-", 1)[0]
    try:
        return float(s)
    except Exception:
        return None


def _sports_verdict(wins: bool, url: str, detail: str, has_stat_corr: bool, checked: str) -> VerifyResult:
    """
    体育已完赛裁决规则：
    - 仅当 ESPN 官箱方向与 outcome 一致时返回 VERIFIED；
    - 方向不一致时绝不直接返回 REFUTED（防赛后 stat correction 与 first official game book 冲突），
      一律返回 PENDING（若含 stat correction / first official game book 规则，附注标准说明）。
    """
    if wins:
        return VerifyResult("VERIFIED", url, detail, checked)
    if has_stat_corr:
        return VerifyResult(
            "PENDING",
            url,
            f"final boxscore disagrees with first-game-book rule, cannot adjudicate ({detail})",
            checked,
        )
    return VerifyResult("PENDING", url, f"ESPN final disagrees with outcome, cannot adjudicate ({detail})", checked)


def _extract_team_pair_hint(event_title: str, description: str) -> Tuple[Optional[str], Optional[str]]:
    m_ev = re.search(r"(.+?)\s+vs\.?\s+(.+?)(?:\s*[:\-|]|$)", event_title or "", re.IGNORECASE)
    if m_ev:
        return m_ev.group(1).strip(), m_ev.group(2).strip()
    m_desc = re.search(r"\bgame\s+between\s+(.+?)\s+and\s+(.+?)(?:,|\.| originally)", description or "", re.IGNORECASE)
    if m_desc:
        return m_desc.group(1).strip(), m_desc.group(2).strip()
    return None, None


def _verify_player_prop(
    sport: str,
    league: str,
    dates: List[str],
    player_name: str,
    stat_key: str,
    threshold: float,
    outcome: str,
    checked: str,
    event_title: str = "",
    description: str = "",
    has_stat_corr: bool = False,
) -> VerifyResult:
    labels_wanted = PLAYER_STAT_ALIASES.get(stat_key.lower())
    if not labels_wanted:
        return VerifyResult("UNSUPPORTED", f"espn:{sport}/{league}", f"不支持的球员统计项: {stat_key}", checked)

    # 优先从事件标题或描述提取对阵双队（避免遍历全联盟）；同时强制最多拉取 MAX_PLAYER_PROP_SUMMARIES (6) 场 summary
    team_a_hint, team_b_hint = _extract_team_pair_hint(event_title, description)

    p_norm = _norm_text(player_name)
    summaries_fetched = 0
    for d in dates:
        sb_url = _espn_scoreboard_url(sport, league, d)
        sb_data = _fetch_espn_json(sb_url)
        if not sb_data:
            continue
        espn_events = sb_data.get("events") or []
        if team_a_hint and team_b_hint:
            matched = _find_espn_event_by_teams(espn_events, team_a_hint, team_b_hint)
            candidate_events = [matched] if matched else []
        else:
            candidate_events = espn_events

        for ev in candidate_events:
            comp = (ev.get("competitions") or [{}])[0]
            completed = bool(((comp.get("status") or {}).get("type") or {}).get("completed"))
            ev_id = ev.get("id")
            if not ev_id:
                continue
            sum_url = f"{ESPN_BASE}/{sport}/{league}/summary?event={ev_id}"
            # 未完赛比赛不拉 boxscore（若已通过队名锁定单场直接返回 PENDING，全联盟扫描时直接跳过未完赛场次）
            if not completed:
                if team_a_hint and team_b_hint:
                    return VerifyResult("PENDING", sum_url, f"球员 {player_name} 所在比赛尚未结束", checked)
                continue
            if summaries_fetched >= MAX_PLAYER_PROP_SUMMARIES:
                return VerifyResult(
                    "PENDING",
                    sb_url,
                    f"球员盘已拉取 {MAX_PLAYER_PROP_SUMMARIES} 场 summary 达上限，fail-closed PENDING",
                    checked,
                )
            summaries_fetched += 1
            sdata = _fetch_espn_json(sum_url)
            if not sdata:
                continue
            players_groups = ((sdata.get("boxscore") or {}).get("players")) or []
            for grp in players_groups:
                for stat_block in grp.get("statistics") or []:
                    labels = [str(x).upper() for x in (stat_block.get("labels") or [])]
                    col_idx = None
                    for want in labels_wanted:
                        if want in labels:
                            col_idx = labels.index(want)
                            break
                    if col_idx is None:
                        continue
                    for ath in stat_block.get("athletes") or []:
                        aname = _norm_text((ath.get("athlete") or {}).get("displayName", ""))
                        if not aname or (aname != p_norm and p_norm not in aname):
                            continue
                        stats_arr = ath.get("stats") or []
                        if col_idx >= len(stats_arr):
                            return VerifyResult("PENDING", sum_url, f"boxscore 缺少 {labels_wanted} 统计列", checked)
                        val = _parse_espn_stat_number(stats_arr[col_idx], labels[col_idx])
                        if val is None:
                            return VerifyResult("PENDING", sum_url, f"球员统计值无法解析: {stats_arr[col_idx]}", checked)
                        if val == threshold:
                            return VerifyResult("UNSUPPORTED", sum_url, f"平盘走水(push): {val} == {threshold}", checked)
                        yes_holds = val > threshold
                        wins = _eval_boolean_outcome(yes_holds, outcome)
                        if wins is None:
                            return VerifyResult("UNSUPPORTED", sum_url, f"无法映射选项: {outcome}", checked)
                        detail = f"ESPN boxscore {ath['athlete']['displayName']} {labels[col_idx]}={val} vs O/U {threshold} -> {outcome} {'WIN' if wins else 'LOSE'}"
                        return _sports_verdict(wins, sum_url, detail, has_stat_corr, checked)

    return VerifyResult("PENDING", f"espn:{sport}/{league}", f"未在 ESPN {dates} boxscore 找到已完赛球员 {player_name}", checked)


def _verify_sports(market: dict, event: dict, outcome: str) -> VerifyResult:
    checked = _utc_iso()
    league_pair = _resolve_espn_league(market, event)
    if not league_pair:
        res_src = str(market.get("resolutionSource") or event.get("resolutionSource") or "")
        return VerifyResult("UNSUPPORTED", res_src or "sports:unsupported", "数据源不在 ESPN 支持范围内", checked)

    sport, league = league_pair
    question = (market.get("question") or "").strip()
    desc = str(market.get("description") or event.get("description") or "")
    desc_l = desc.lower()
    has_stat_corr = ("stat correction" in desc_l) or ("first official game book" in desc_l)
    parsed = parse_threshold(question)
    dates = _candidate_espn_dates(market, event)

    # 情况 1: 球员数据盘 "<Player>: <Stat> O/U <X>"
    m_prop = re.match(r"^([^:]+?):\s*([A-Za-z0-9\-\s]+?)\s+O/U\s+(\d+(?:\.\d+)?)\s*$", question, re.IGNORECASE)
    if m_prop and " vs" not in m_prop.group(1).lower():
        player_name = m_prop.group(1).strip()
        stat_key = m_prop.group(2).strip().lower()
        thr = float(m_prop.group(3))
        if stat_key in PLAYER_STAT_ALIASES:
            return _verify_player_prop(
                sport, league, dates, player_name, stat_key, thr, outcome, checked,
                event_title=str(event.get("title") or ""),
                description=desc,
                has_stat_corr=has_stat_corr,
            )

    # 拉取 ESPN scoreboard 匹配赛事（带 10 分钟缓存）
    espn_events: List[dict] = []
    sb_source = f"{ESPN_BASE}/{sport}/{league}/scoreboard"
    for d in dates:
        sb_data = _fetch_espn_json(_espn_scoreboard_url(sport, league, d))
        if sb_data:
            espn_events.extend(sb_data.get("events") or [])
    if not espn_events:
        return VerifyResult("PENDING", sb_source, f"ESPN scoreboard 无赛事数据(dates={dates})", checked)

    # 情况 2: 比赛总分 "Team A vs. Team B: O/U 158.5"
    m_ou = re.match(r"^(.+?)\s+vs\.?\s+(.+?):\s*O/U\s+(\d+(?:\.\d+)?)\s*$", question, re.IGNORECASE)
    if m_ou and parsed and parsed["kind"] == "ou":
        team_a, team_b, thr = m_ou.group(1).strip(), m_ou.group(2).strip(), parsed["threshold"]
        ev_match = _find_espn_event_by_teams(espn_events, team_a, team_b)
        if not ev_match:
            return VerifyResult("PENDING", sb_source, f"ESPN 未匹配到赛事: {team_a} vs {team_b}", checked)
        comp = (ev_match.get("competitions") or [{}])[0]
        if not bool(((comp.get("status") or {}).get("type") or {}).get("completed")):
            return VerifyResult("PENDING", f"{ESPN_BASE}/{sport}/{league}/summary?event={ev_match.get('id')}", "赛事尚未完赛(completed=False)", checked)
        comps = comp.get("competitors") or []
        try:
            total_pts = sum(float(c["score"]) for c in comps[:2])
        except Exception:
            return VerifyResult("PENDING", sb_source, "ESPN 比分解析失败", checked)
        if total_pts == thr:
            return VerifyResult("UNSUPPORTED", sb_source, f"总分走水(push): {total_pts} == {thr}", checked)
        wins = _eval_boolean_outcome(total_pts > thr, outcome)
        if wins is None:
            return VerifyResult("UNSUPPORTED", sb_source, f"无法映射选项: {outcome}", checked)
        ev_url = f"{ESPN_BASE}/{sport}/{league}/summary?event={ev_match.get('id')}"
        detail = f"ESPN final total={total_pts:g} ({comps[0]['team']['shortDisplayName']} {comps[0]['score']} - {comps[1]['team']['shortDisplayName']} {comps[1]['score']}) vs O/U {thr} -> {outcome} {'WIN' if wins else 'LOSE'}"
        return _sports_verdict(wins, ev_url, detail, has_stat_corr, checked)

    # 情况 3: 让分盘 "Spread: Team (-19.5)"
    if parsed and parsed["kind"] == "spread":
        fav_team, line = parsed["team"], parsed["line"]
        outcomes_list = _safe_json_loads(market.get("outcomes"), [])
        opp_team = next((o for o in outcomes_list if _norm_text(o) != _norm_text(fav_team)), None)
        ev_match = _find_espn_event_by_teams(espn_events, fav_team, opp_team)
        if not ev_match:
            return VerifyResult("PENDING", sb_source, f"ESPN 未匹配到让分赛事: {fav_team} vs {opp_team}", checked)
        comp = (ev_match.get("competitions") or [{}])[0]
        if not bool(((comp.get("status") or {}).get("type") or {}).get("completed")):
            return VerifyResult("PENDING", f"{ESPN_BASE}/{sport}/{league}/summary?event={ev_match.get('id')}", "赛事尚未完赛(completed=False)", checked)
        comps = comp.get("competitors") or []
        fav_comp = next((c for c in comps if _team_matches(fav_team, c)), None)
        opp_comp = next((c for c in comps if c is not fav_comp), None)
        if not fav_comp or not opp_comp:
            return VerifyResult("PENDING", sb_source, "无法在 ESPN 赛事中对齐主客队", checked)
        diff = float(fav_comp["score"]) - float(opp_comp["score"])
        adj = diff + line  # line 为负数如 -19.5，diff + (-19.5) > 0 表示让分方赢盘
        if adj == 0:
            return VerifyResult("UNSUPPORTED", sb_source, f"让分走水(push): diff={diff}, line={line}", checked)
        fav_covered = adj > 0
        if _team_matches(outcome, fav_comp):
            wins = fav_covered
        elif _team_matches(outcome, opp_comp):
            wins = not fav_covered
        else:
            return VerifyResult("UNSUPPORTED", sb_source, f"选项 {outcome} 与让分双方无法对齐", checked)
        ev_url = f"{ESPN_BASE}/{sport}/{league}/summary?event={ev_match.get('id')}"
        detail = f"ESPN final {fav_comp['team']['shortDisplayName']} {fav_comp['score']} vs {opp_comp['team']['shortDisplayName']} {opp_comp['score']} (line {line:+g}) -> {outcome} {'WIN' if wins else 'LOSE'}"
        return _sports_verdict(wins, ev_url, detail, has_stat_corr, checked)

    # 情况 4: 胜负盘 "Team A vs. Team B"
    m_ml = re.match(r"^(.+?)\s+vs\.?\s+(.+?)(?:\s*\(W\))?$", question, re.IGNORECASE)
    if m_ml:
        team_a, team_b = m_ml.group(1).strip(), m_ml.group(2).strip()
        ev_match = _find_espn_event_by_teams(espn_events, team_a, team_b)
        if not ev_match:
            return VerifyResult("PENDING", sb_source, f"ESPN 未匹配到胜负盘赛事: {team_a} vs {team_b}", checked)
        comp = (ev_match.get("competitions") or [{}])[0]
        if not bool(((comp.get("status") or {}).get("type") or {}).get("completed")):
            return VerifyResult("PENDING", f"{ESPN_BASE}/{sport}/{league}/summary?event={ev_match.get('id')}", "赛事尚未完赛(completed=False)", checked)
        comps = comp.get("competitors") or []
        target_comp = next((c for c in comps if _team_matches(outcome, c)), None)
        if not target_comp:
            return VerifyResult("UNSUPPORTED", sb_source, f"选项 {outcome} 与比赛队伍不匹配", checked)
        scores = [float(c["score"]) for c in comps[:2]]
        if scores[0] == scores[1]:
            return VerifyResult("UNSUPPORTED", sb_source, f"平局比分 {scores[0]:g}-{scores[1]:g}", checked)
        winner_flag = target_comp.get("winner")
        if winner_flag is None:
            other_comp = next(c for c in comps[:2] if c is not target_comp)
            wins = float(target_comp["score"]) > float(other_comp["score"])
        else:
            wins = bool(winner_flag)
        ev_url = f"{ESPN_BASE}/{sport}/{league}/summary?event={ev_match.get('id')}"
        detail = f"ESPN final {comps[0]['team']['shortDisplayName']} {comps[0]['score']} - {comps[1]['team']['shortDisplayName']} {comps[1]['score']} -> {outcome} {'WIN' if wins else 'LOSE'}"
        return _sports_verdict(wins, ev_url, detail, has_stat_corr, checked)

    return VerifyResult("UNSUPPORTED", f"espn:{sport}/{league}", f"未支持的体育盘口模板: {question[:80]}", checked)


# ======================================================================
# 3. IMF PortWatch Verifier (portwatch.imf.org / ArcGIS Daily_Chokepoints_Data)
# ======================================================================
def _resolve_portwatch_chokepoint(raw_name: str) -> Optional[str]:
    key = re.sub(r"\s+", " ", (raw_name or "").strip().lower())
    if key in PORTWATCH_CHOKEPOINT_MAP:
        return PORTWATCH_CHOKEPOINT_MAP[key]
    for alias, canonical in PORTWATCH_CHOKEPOINT_MAP.items():
        if alias in key or key in alias:
            return canonical
    return None


def _verify_portwatch(market: dict, event: dict, outcome: str) -> VerifyResult:
    checked = _utc_iso()
    question = (market.get("question") or "").strip()
    desc = str(market.get("description") or event.get("description") or "")
    res_src = str(market.get("resolutionSource") or event.get("resolutionSource") or "").strip()

    m = re.search(
        r"\b(\d+(?:,\d{3})*)\+\s*ships?\s+transit\s+(?:the\s+)?(.+?)\s+(?:(on\s+any\s+day)\s+)?week\s+of\s+([A-Za-z]+\s+\d{1,2})(?:,?\s*(\d{4}))?",
        question,
        re.IGNORECASE,
    )
    if not m:
        return VerifyResult("UNSUPPORTED", res_src or "portwatch.imf.org", f"无法解析航运周盘模板: {question[:80]}", checked)

    threshold = int(m.group(1).replace(",", ""))
    chokepoint_raw = m.group(2).strip()
    is_any_day = bool(m.group(3)) or ("on any single date" in desc.lower())
    month_day_str = m.group(4).strip()
    year_str = m.group(5)

    portname = _resolve_portwatch_chokepoint(chokepoint_raw)
    if not portname:
        return VerifyResult("UNSUPPORTED", res_src or "portwatch.imf.org", f"未映射的 PortWatch 咽喉: {chokepoint_raw}", checked)

    # 推断年份（优先从题干，其次从描述日期，再回退 endDate）
    if not year_str:
        m_yr = re.search(rf"\b{re.escape(month_day_str)},\s*(\d{{4}})\b", desc, re.IGNORECASE)
        if m_yr:
            year_str = m_yr.group(1)
        else:
            ed = _parse_iso(market.get("endDate") or event.get("endDate"))
            year_str = str(ed.year) if ed else str(_utc_now().year)

    try:
        start_dt = datetime.strptime(f"{month_day_str} {year_str}", "%B %d %Y").date()
    except Exception:
        try:
            start_dt = datetime.strptime(f"{month_day_str} {year_str}", "%b %d %Y").date()
        except Exception:
            return VerifyResult("UNSUPPORTED", res_src or "portwatch.imf.org", f"无法解析周起始日期: {month_day_str} {year_str}", checked)

    end_dt = start_dt + timedelta(days=6)
    safe_port = portname.replace("'", "''")
    where_clause = (
        f"portname = '{safe_port}' AND date >= DATE '{start_dt.isoformat()}' "
        f"AND date <= DATE '{end_dt.isoformat()}'"
    )
    cache_url = f"{PORTWATCH_QUERY_URL}?where={where_clause}"
    now_ts = time.time()
    cached = _ESPN_JSON_CACHE.get(cache_url)
    if cached and cached[0] > now_ts:
        data = cached[1]
    else:
        resp = requests.get(
            PORTWATCH_QUERY_URL,
            params={"where": where_clause, "outFields": "date,portname,n_total,n_container,n_dry_bulk,n_general_cargo,n_roro,n_tanker", "f": "json"},
            timeout=REQUEST_TIMEOUT_SEC,
        )
        data = resp.json() if resp.status_code == 200 else None
        _ESPN_JSON_CACHE[cache_url] = (now_ts + CACHE_TTL_SEC, data)

    if not data or not data.get("features"):
        return VerifyResult("PENDING", res_src or PORTWATCH_QUERY_URL, f"PortWatch 尚未发布 {portname} {start_dt}..{end_dt} 数据", checked)

    daily_vals: List[int] = []
    seen_dates = set()
    for feat in data["features"]:
        attr = feat.get("attributes") or {}
        d_key = attr.get("date")
        if d_key in seen_dates:
            continue
        seen_dates.add(d_key)
        if attr.get("n_total") is not None:
            daily_vals.append(int(attr["n_total"]))
        else:
            parts = [attr.get(k) for k in ("n_container", "n_dry_bulk", "n_general_cargo", "n_roro", "n_tanker")]
            if all(p is not None for p in parts):
                daily_vals.append(sum(int(p) for p in parts))

    if len(daily_vals) < 7:
        return VerifyResult(
            "PENDING",
            res_src or PORTWATCH_QUERY_URL,
            f"PortWatch {portname} {start_dt}..{end_dt} 仅发布 {len(daily_vals)}/7 天数据，fail-closed PENDING",
            checked,
        )

    actual = max(daily_vals) if is_any_day else sum(daily_vals)
    yes_holds = actual >= threshold
    wins = _eval_boolean_outcome(yes_holds, outcome)
    if wins is None:
        return VerifyResult("UNSUPPORTED", res_src or PORTWATCH_QUERY_URL, f"无法映射航运选项: {outcome}", checked)

    mode_lbl = "max_daily" if is_any_day else "weekly_sum"
    evidence = (
        f"IMF PortWatch {portname} ({start_dt}..{end_dt}, 7/7 days, daily={daily_vals}): "
        f"{mode_lbl}={actual} vs {threshold}+ -> {outcome} {'WIN' if wins else 'LOSE'}"
    )
    return VerifyResult("VERIFIED" if wins else "REFUTED", res_src or PORTWATCH_QUERY_URL, evidence, checked)


# ======================================================================
# 主入口: verify_outcome(market, outcome)
# ======================================================================
def verify_outcome(market: dict, outcome: str) -> VerifyResult:
    """
    独立事实核验主入口：
    - 按 (market_id, outcome) 缓存 10 分钟
    - 按 feeType / resolutionSource 分派到 sports、weather 或 portwatch 验证器；其余一律 UNSUPPORTED
    - 任何异常一律 fail-closed 转为 PENDING
    """
    mid = str(market.get("id") or "")
    out_key = str(outcome or "").strip()
    cache_key = (mid, out_key)
    now_ts = time.time()

    if mid:
        cached = _VERIFY_CACHE.get(cache_key)
        if cached and cached[0] > now_ts:
            return cached[1]

    checked = _utc_iso()
    try:
        ev = (market.get("events") or [{}])[0]
        fee_type = str(market.get("feeType") or "").lower()
        res_src = str(market.get("resolutionSource") or ev.get("resolutionSource") or "").lower()
        desc_l = str(market.get("description") or ev.get("description") or "").lower()

        if fee_type.startswith("sports") or market.get("sportsMarketType"):
            result = _verify_sports(market, ev, out_key)
        elif fee_type == "weather_fees" or "aviationweather.gov" in res_src:
            result = _verify_weather(market, ev, out_key)
        elif "portwatch.imf.org" in res_src or "portwatch.imf.org" in desc_l:
            result = _verify_portwatch(market, ev, out_key)
        else:
            result = VerifyResult(
                "UNSUPPORTED",
                fee_type or "unknown",
                f"当前仅支持 sports/weather/portwatch 独立核验，暂不支持 {fee_type or 'unknown'}",
                checked,
            )
    except Exception as e:
        result = VerifyResult("PENDING", "verifier:exception", f"核验异常(fail-closed): {type(e).__name__}: {e}", checked)

    if mid:
        _VERIFY_CACHE[cache_key] = (now_ts + CACHE_TTL_SEC, result)
    return result
