#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
대한민국 중앙행정기관 유튜브 채널 '매일 아침 뜨는 영상' 수집기

channels.json(51개 기관)을 읽어 각 채널의 YouTube RSS에서 최신 15개 영상을 병렬 수집하고,
최근 7일 영상에 대해 ① 절대 조회수 순위와 ② 채널 평소(중앙값) 대비 급상승 배수를 계산한 뒤,
상위 후보 영상(조회수·급상 각 상위 60개, 화면에 노출되는 카드 전체)에 대해
쇼츠/일반 여부를 판별하고 data.json 과 index.html 을 생성한다.

사용법:
    python3 update.py               # 전체 실행 (data.json + index.html 생성)
    python3 update.py --skip-shorts # 쇼츠 판별 생략 (빠른 테스트)

매일 아침 스케줄 실행:
    python3 update.py && git add -A && git commit -m "chore: update $(date +%F)" && git push
"""
from __future__ import annotations

import argparse
import concurrent.futures as futures
import http.client
import json
import os
import re
import statistics
import sys
import time
import urllib.error
import urllib.request
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta, timezone
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent
CHANNELS_PATH = BASE_DIR / "channels.json"
DATA_PATH = BASE_DIR / "data.json"
HTML_PATH = BASE_DIR / "index.html"

KST = timezone(timedelta(hours=9))
RSS_URL = "https://www.youtube.com/feeds/videos.xml?channel_id={cid}"
WINDOW_DAYS = 7            # 최근 7일 이내 업로드 영상 대상
TOP_N = 50                 # (참고) 각 기준 상위 50개 — 쇼츠 판별은 표시 목록 전체(MAX_LIST) 기준
MIN_VIEWS = 1000           # 급상승 배수 계산 최소 조회수 (노이즈 방지)
MAX_LIST = 60              # 탭별 화면 표시 최대 개수
USER_AGENT = (
    "Mozilla/5.0 (Linux; Android 14; SM-S921N) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/124.0 Mobile Safari/537.36"
)
# 쇼츠 판별은 데스크톱 UA로 요청해야 /shorts/ → /watch(303) 리다이렉트가 나온다.
# (모바일 UA는 m.youtube.com/shorts/ 로 302를 돌려줘 판별이 안 됨)
USER_AGENT_DESKTOP = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
)
NS = {
    "atom": "http://www.w3.org/2005/Atom",
    "yt": "http://www.youtube.com/xml/schemas/2015",
    "media": "http://search.yahoo.com/mrss/",
}


def log(msg: str) -> None:
    print(msg, file=sys.stderr, flush=True)


# --------------------------------------------------------------------------- #
# HTTP
# --------------------------------------------------------------------------- #
def fetch_bytes(url: str, timeout: int = 20, retries: int = 2) -> bytes:
    last = None
    for attempt in range(retries + 1):
        try:
            req = urllib.request.Request(
                url,
                headers={
                    "User-Agent": USER_AGENT,
                    "Accept-Language": "ko-KR,ko;q=0.9,en;q=0.8",
                },
            )
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                if resp.status != 200:
                    raise urllib.error.HTTPError(url, resp.status, "bad status", resp.headers, None)
                return resp.read()
        except Exception as exc:  # noqa: BLE001
            last = exc
            if attempt < retries:
                time.sleep(1.2 * (attempt + 1))
    raise last  # type: ignore[misc]


def check_shorts(video_id: str, timeout: int = 15) -> bool | None:
    """https://www.youtube.com/shorts/{id} 를 리다이렉트 미허용으로 요청.
    200 → 쇼츠, /watch 로의 3xx → 일반 영상. 판별 실패 시 None."""
    path = f"/shorts/{video_id}"
    for attempt in range(2):
        conn = None
        try:
            conn = http.client.HTTPSConnection("www.youtube.com", timeout=timeout)
            conn.request("HEAD", path, headers={"User-Agent": USER_AGENT_DESKTOP, "Accept-Language": "ko-KR,ko;q=0.9"})
            resp = conn.getresponse()
            code = resp.status
            loc = resp.getheader("Location") or ""
            resp.read()
            if code == 200:
                return True
            if code in (301, 302, 303, 307, 308) and "/watch" in loc:
                return False
            if code == 404:
                return None
        except Exception as exc:  # noqa: BLE001
            if attempt == 1:
                log(f"  ! shorts check failed {video_id}: {exc}")
        finally:
            if conn is not None:
                conn.close()
        time.sleep(0.4)
    return None


# --------------------------------------------------------------------------- #
# 수집
# --------------------------------------------------------------------------- #
def parse_feed(xml_bytes: bytes, ch: dict) -> list[dict]:
    root = ET.fromstring(xml_bytes)
    out = []
    for entry in root.findall("atom:entry", NS):
        vid = (entry.findtext("yt:videoId", default="", namespaces=NS) or "").strip()
        if not vid:
            continue
        title = (entry.findtext("atom:title", default="", namespaces=NS) or "").strip()
        published = (entry.findtext("atom:published", default="", namespaces=NS) or "").strip()
        group = entry.find("media:group", NS)
        thumb = ""
        views = None
        if group is not None:
            t = group.find("media:thumbnail", NS)
            if t is not None:
                thumb = t.get("url") or ""
            stat = group.find(".//media:statistics", NS)  # media:community 안에 중첩
            if stat is not None:
                try:
                    views = int(stat.get("views") or 0)
                except ValueError:
                    views = None
        if not thumb:
            thumb = f"https://i.ytimg.com/vi/{vid}/hqdefault.jpg"
        try:
            pub_dt = datetime.fromisoformat(published)
        except ValueError:
            pub_dt = None
        out.append(
            {
                "id": vid,
                "title": title,
                "url": f"https://www.youtube.com/watch?v={vid}",
                "thumbnail": thumb,
                "published": pub_dt.astimezone(timezone.utc).isoformat() if pub_dt else None,
                "views": views,
                "channel": ch["name"],
                "category": ch.get("category", ""),
                "channel_id": ch["channel_id"],
            }
        )
    return out


def collect_channel(ch: dict) -> dict:
    try:
        xml = fetch_bytes(RSS_URL.format(cid=ch["channel_id"]))
        videos = parse_feed(xml, ch)[:15]
        return {"channel": ch, "videos": videos, "ok": True}
    except Exception as exc:  # noqa: BLE001
        return {"channel": ch, "videos": [], "ok": False, "error": str(exc)[:200]}


# --------------------------------------------------------------------------- #
# 분석
# --------------------------------------------------------------------------- #
def human_ratio(r: float) -> str:
    if r >= 100:
        return f"{r:,.0f}배"
    if r >= 10:
        return f"{r:.1f}배"
    return f"{r:.1f}배"


def build_data(channels: list[dict], skip_shorts: bool = False) -> dict:
    now_utc = datetime.now(timezone.utc)
    cutoff = now_utc - timedelta(days=WINDOW_DAYS)

    results: list[dict] = []
    with futures.ThreadPoolExecutor(max_workers=12) as pool:
        for res in pool.map(collect_channel, channels):
            results.append(res)

    ok = [r for r in results if r["ok"]]
    failed = [r for r in results if not r["ok"]]
    log(f"RSS 수집: 성공 {len(ok)}/{len(channels)}" + (f", 실패 {len(failed)}" if failed else ""))

    videos: list[dict] = []
    for res in results:
        ch = res["channel"]
        feed_videos = res["videos"]
        if not feed_videos:
            continue

        def to_dt(v):
            try:
                return datetime.fromisoformat(v["published"]) if v["published"] else None
            except ValueError:
                return None

        # 채널 '평소' 기준: 7일 밖 영상이 충분하면(5개 이상) 그 중앙값,
        # 부족한 채널은 이 영상만 뺀 피드 전체 중앙값 (피드가 15개뿐이라 경계에서 흔들리지 않게)
        older = [v["views"] for v in feed_videos if (to_dt(v) and to_dt(v) < cutoff) and v["views"] is not None]

        def baseline_for(vid):
            if len(older) >= 5:
                return statistics.median(older)
            others = [x["views"] for x in feed_videos if x["id"] != vid and x["views"] is not None]
            return statistics.median(others) if others else 0

        for v in feed_videos:
            pub = to_dt(v)
            if pub is None or pub < cutoff:
                continue
            v = dict(v)
            v["channel"] = ch["name"]
            v["category"] = ch.get("category", "")
            v["channel_id"] = ch["channel_id"]
            baseline = baseline_for(v["id"])
            v["baseline_median"] = int(baseline) if baseline else 0
            views = v["views"] or 0
            v["ratio"] = round(views / baseline, 2) if baseline and baseline > 0 else None
            videos.append(v)

    log(f"최근 {WINDOW_DAYS}일 영상: {len(videos)}개")

    # ① 절대 조회수 순
    by_views = sorted(videos, key=lambda v: (v["views"] or 0), reverse=True)
    for i, v in enumerate(by_views, 1):
        v["rank_views"] = i

    # ② 평소 대비 급상승 (최소 조회수 기준 적용)
    eligible = [v for v in videos if (v["views"] or 0) >= MIN_VIEWS and v["ratio"]]
    by_surge = sorted(eligible, key=lambda v: v["ratio"], reverse=True)
    for i, v in enumerate(by_surge, 1):
        v["rank_surge"] = i

    # 쇼츠 판별 후보: 두 기준의 표시 목록(각 상위 MAX_LIST) 합집합 → 화면에 뜨는 모든 카드에 뱃지 부여
    candidates = {v["id"]: v for v in by_views[:MAX_LIST] + by_surge[:MAX_LIST]}
    if skip_shorts:
        log("쇼츠 판별 생략(--skip-shorts)")
        for v in candidates.values():
            v["is_short"] = None
    else:
        log(f"쇼츠 판별: {len(candidates)}개 요청")
        done = 0

        def work(vid):
            return vid, check_shorts(vid)

        with futures.ThreadPoolExecutor(max_workers=10) as pool:
            for vid, is_short in pool.map(work, list(candidates)):
                candidates[vid]["is_short"] = is_short
                done += 1
        shorts_n = sum(1 for v in candidates.values() if v["is_short"] is True)
        log(f"쇼츠 판별 완료: 쇼츠 {shorts_n} / 일반 {sum(1 for v in candidates.values() if v['is_short'] is False)}"
            f" / 미판별 {sum(1 for v in candidates.values() if v['is_short'] is None)}")

    for v in videos:
        v.setdefault("is_short", None)
        v["is_short"] = candidates.get(v["id"], {}).get("is_short", v.get("is_short"))

    # 화면 표시용: 탭별 상위 목록 (조합 순서 유지)
    def slim(v):
        return {
            "id": v["id"],
            "title": v["title"],
            "url": v["url"],
            "thumbnail": v["thumbnail"],
            "published": v["published"],
            "views": v["views"] or 0,
            "channel": v["channel"],
            "category": v["category"],
            "channel_id": v["channel_id"],
            "baseline_median": v["baseline_median"],
            "ratio": v["ratio"],
            "is_short": v["is_short"],
            "rank_views": v["rank_views"],
            "rank_surge": v.get("rank_surge"),
        }

    top_views = [slim(v) for v in by_views[:MAX_LIST]]
    top_surge = [slim(v) for v in by_surge[:MAX_LIST]]

    channel_names = sorted({ch["name"] for ch in channels})

    return {
        "generated_at": now_utc.isoformat(),
        "generated_at_kst": now_utc.astimezone(KST).strftime("%Y.%m.%d %H:%M"),
        "window_days": WINDOW_DAYS,
        "min_views": MIN_VIEWS,
        "channel_count": len(channels),
        "channel_ok": len(ok),
        "failed_channels": [r["channel"]["name"] for r in failed],
        "channel_names": channel_names,
        "total_recent_videos": len(videos),
        "shorts_count": sum(1 for v in videos if v["is_short"] is True),
        "top_views": top_views,
        "top_surge": top_surge,
    }


# --------------------------------------------------------------------------- #
# HTML
# --------------------------------------------------------------------------- #
HTML_TEMPLATE = r"""<!DOCTYPE html>
<html lang="ko">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1, viewport-fit=cover">
<meta name="theme-color" content="#0b57d0">
<title>정부부처 유튜브 — 매일 아침 뜨는 영상</title>
<meta name="description" content="대한민국 중앙행정기관 51개 유튜브 채널의 최근 7일 영상을 조회수와 평소 대비 급상승 배수로 모아 봅니다.">
<style>
  :root{
    --bg:#f4f6f9; --card:#ffffff; --ink:#111827; --ink2:#4b5563; --ink3:#8b95a1;
    --line:#e5e8ec; --accent:#0b57d0; --accent-soft:#e8f0fe;
    --hot:#e5484d; --hot-soft:#fdecec; --surge:#0f8a5f; --surge-soft:#e6f6ef;
    --short:#c0247d; --short-soft:#fbeaf4; --radius:14px;
  }
  *{box-sizing:border-box;-webkit-tap-highlight-color:transparent}
  html,body{margin:0;padding:0}
  body{
    background:var(--bg); color:var(--ink);
    font-family:-apple-system,BlinkMacSystemFont,"Apple SD Gothic Neo","Pretendard","Noto Sans KR","Malgun Gothic",sans-serif;
    font-size:15px; line-height:1.45;
    -webkit-text-size-adjust:100%;
  }
  a{color:inherit;text-decoration:none}
  .wrap{max-width:760px;margin:0 auto;padding:0 12px 40px}

  /* header */
  header{position:sticky;top:0;z-index:20;background:rgba(244,246,249,.93);backdrop-filter:saturate(180%) blur(12px);border-bottom:1px solid var(--line)}
  .head-in{max-width:760px;margin:0 auto;padding:12px 12px 10px}
  .brand{display:flex;align-items:center;gap:8px;font-weight:800;font-size:19px;letter-spacing:-.4px}
  .brand .dot{width:9px;height:9px;border-radius:50%;background:var(--accent);box-shadow:0 0 0 4px var(--accent-soft)}
  .meta{margin-top:5px;font-size:12px;color:var(--ink2);display:flex;flex-wrap:wrap;gap:4px 10px}
  .meta b{color:var(--ink);font-weight:600}
  .tabs{display:flex;gap:8px;margin-top:10px}
  .tab{
    flex:1;appearance:none;border:1px solid var(--line);background:var(--card);color:var(--ink2);
    border-radius:11px;padding:10px 6px;font-size:14px;font-weight:700;font-family:inherit;cursor:pointer;
    transition:background .15s,color .15s,border-color .15s;
  }
  .tab[aria-selected="true"]{background:var(--accent);border-color:var(--accent);color:#fff;box-shadow:0 2px 8px rgba(11,87,208,.22)}
  .filters{display:flex;gap:8px;margin-top:8px}
  .chips{display:flex;gap:6px;flex:0 0 auto}
  .chip{
    appearance:none;border:1px solid var(--line);background:var(--card);color:var(--ink2);
    border-radius:999px;padding:7px 12px;font-size:13px;font-weight:600;font-family:inherit;cursor:pointer;white-space:nowrap;
  }
  .chip[aria-pressed="true"]{background:var(--ink);border-color:var(--ink);color:#fff}
  .search{flex:1;min-width:0;position:relative}
  .search input{
    width:100%;padding:8px 30px 8px 12px;border:1px solid var(--line);border-radius:999px;
    font-size:13px;font-family:inherit;background:var(--card);color:var(--ink);outline:none;
  }
  .search input:focus{border-color:var(--accent);box-shadow:0 0 0 3px var(--accent-soft)}
  .search .x{position:absolute;right:4px;top:50%;transform:translateY(-50%);border:0;background:transparent;color:var(--ink3);font-size:16px;padding:4px 7px;cursor:pointer;display:none}
  .search.has-value .x{display:block}

  /* note */
  .note{margin:12px 0 0;font-size:12px;color:var(--ink2);background:#fff;border:1px solid var(--line);border-radius:12px;padding:10px 12px}
  .note strong{color:var(--ink)}
  .note.warn{border-color:#f3d1d1;background:#fff7f7}

  /* list */
  .count{display:flex;justify-content:space-between;align-items:baseline;margin:14px 2px 8px;font-size:12.5px;color:var(--ink3)}
  .count b{color:var(--ink2)}
  .list{display:flex;flex-direction:column;gap:10px}
  .card{
    display:flex;gap:10px;background:var(--card);border:1px solid var(--line);border-radius:var(--radius);
    padding:10px;align-items:flex-start;
  }
  .rank{
    flex:0 0 26px;text-align:center;font-weight:800;font-size:14px;color:var(--ink3);
    font-variant-numeric:tabular-nums;padding-top:2px;
  }
  .rank.top1{color:var(--hot)}
  .rank.top2{color:#d97706}
  .rank.top3{color:var(--surge)}
  .thumb{
    flex:0 0 116px;width:116px;aspect-ratio:16/9;border-radius:9px;overflow:hidden;background:#e9edf2;position:relative;
  }
  .thumb img{width:100%;height:100%;object-fit:cover;display:block}
  .body{flex:1;min-width:0}
  .badges{display:flex;flex-wrap:wrap;gap:4px;margin-bottom:4px;align-items:center}
  .badge{font-size:10.5px;font-weight:700;border-radius:5px;padding:2px 6px;letter-spacing:-.1px}
  .badge.ch{background:#eef1f5;color:#39485c;max-width:150px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
  .badge.short{background:var(--short-soft);color:var(--short)}
  .badge.video{background:#eef1f5;color:#5b6878}
  .title{font-size:13.5px;font-weight:700;line-height:1.36;margin:0;display:-webkit-box;-webkit-line-clamp:3;-webkit-box-orient:vertical;overflow:hidden;word-break:keep-all}
  .title a:hover{color:var(--accent)}
  .stats{display:flex;flex-wrap:wrap;gap:4px 10px;margin-top:5px;font-size:11.5px;color:var(--ink3);font-variant-numeric:tabular-nums}
  .stats .v{color:var(--ink2);font-weight:600}
  .ratio{font-weight:700;color:var(--surge)}
  .ratio.mid{color:#0b7a54}
  .ratio.low{color:var(--ink3)}
  .empty{background:#fff;border:1px dashed var(--line);border-radius:var(--radius);padding:36px 16px;text-align:center;color:var(--ink3);font-size:13.5px}
  footer{margin-top:22px;font-size:11.5px;color:var(--ink3);text-align:center;line-height:1.7}
  footer a{color:var(--ink2);text-decoration:underline;text-underline-offset:2px}

  @media (max-width:380px){
    .thumb{flex-basis:96px;width:96px}
    .brand{font-size:17px}
  }
  @media (min-width:640px){
    .thumb{flex-basis:150px;width:150px}
    .title{font-size:14.5px;-webkit-line-clamp:2}
  }</style>
</head>
<body>
<header>
  <div class="head-in">
    <div class="brand"><span class="dot"></span>정부부처 유튜브 · 매일 아침 뜨는 영상</div>
    <div class="meta" id="meta"></div>
    <div class="tabs" role="tablist" aria-label="기준 선택">
      <button class="tab" id="tab-views" role="tab" aria-selected="true" aria-controls="list" data-tab="views">🔥 조회수 TOP</button>
      <button class="tab" id="tab-surge" role="tab" aria-selected="false" aria-controls="list" data-tab="surge">📈 평소 대비 급상승</button>
    </div>
    <div class="filters">
      <div class="chips" role="group" aria-label="영상 유형">
        <button class="chip" data-type="all" aria-pressed="true">전체</button>
        <button class="chip" data-type="video" aria-pressed="false">일반</button>
        <button class="chip" data-type="short" aria-pressed="false">쇼츠</button>
      </div>
      <div class="search" id="searchWrap">
        <input id="q" type="search" inputmode="search" enterkeyhint="search" placeholder="기관명 검색" aria-label="기관명 검색" autocomplete="off">
        <button class="x" id="qClear" aria-label="검색어 지우기" type="button">✕</button>
      </div>
    </div>
  </div>
</header>

<main class="wrap">
  <div id="noteSlot"></div>
  <div class="count"><span id="countText"></span><span id="sortText"></span></div>
  <div class="list" id="list" role="tabpanel" aria-labelledby="tab-views"></div>
  <footer>
    데이터: 각 기관 공식 유튜브 채널 RSS · 조회수는 RSS 시점 기준<br>
    급상승 배수 = 이 영상 조회수 ÷ 채널 기존 영상 조회수 중앙값 (<span id="mv"></span>회 이상만)<br>
    <a href="https://github.com/__REPO__" target="_blank" rel="noopener">소스 · GitHub</a> · 매일 오전 9시 자동 갱신
  </footer>
</main>

<script id="payload" type="application/json">__DATA__</script>
<script>
(function(){
  var D = JSON.parse(document.getElementById('payload').textContent);
  var state = {tab:'views', type:'all', q:''};

  function fmtViews(n){
    if(n == null) return '-';
    if(n >= 100000000) return (n/100000000).toFixed(1).replace(/\.0$/,'') + '억';
    if(n >= 10000) return (n/10000).toFixed(1).replace(/\.0$/,'') + '만';
    return n.toLocaleString('ko-KR');
  }
  function fmtRatio(r){
    if(r == null) return '-';
    return (r >= 100 ? Math.round(r).toLocaleString('ko-KR') : r.toFixed(1)) + '배';
  }
  function fmtDate(iso){
    if(!iso) return '';
    var d = new Date(iso);
    if(isNaN(d)) return '';
    var k = new Date(d.getTime() + 9*3600*1000); // KST
    var wd = ['일','월','화','수','목','금','토'][k.getUTCDay()];
    var p = function(x){return (x<10?'0':'')+x;};
    return (k.getUTCMonth()+1) + '.' + p(k.getUTCDate()) + ' (' + wd + ') ' + p(k.getUTCHours()) + ':' + p(k.getUTCMinutes());
  }
  function esc(s){
    return String(s).replace(/[&<>"']/g, function(c){
      return {'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c];
    });
  }
  function ratioClass(r){ return r >= 10 ? '' : (r >= 3 ? 'mid' : 'low'); }

  document.getElementById('meta').innerHTML =
    '<span><b>' + esc(D.generated_at_kst) + '</b> 업데이트</span>' +
    '<span>매일 09:00 갱신</span>' +
    '<span>기관 <b>' + D.channel_count + '곳</b></span>' +
    '<span>최근 ' + D.window_days + '일</span>';
  document.getElementById('mv').textContent = D.min_views.toLocaleString('ko-KR');
  if(D.failed_channels && D.failed_channels.length){
    document.getElementById('noteSlot').innerHTML =
      '<div class="note warn">이번 수집에서 응답이 없던 기관: ' + esc(D.failed_channels.join(', ')) + '</div>';
  }

  function rows(){
    var arr = state.tab === 'views' ? D.top_views : D.top_surge;
    var q = state.q.trim().toLowerCase();
    return arr.filter(function(v){
      if(state.type === 'short' && v.is_short !== true) return false;
      if(state.type === 'video' && v.is_short === true) return false;
      if(q && v.channel.toLowerCase().indexOf(q) === -1 && (v.title||'').toLowerCase().indexOf(q) === -1) return false;
      return true;
    });
  }

  function render(){
    var list = document.getElementById('list');
    var arr = rows();
    var rankKey = state.tab === 'views' ? 'rank_views' : 'rank_surge';
    document.getElementById('countText').innerHTML = '<b>' + arr.length + '</b>개 영상 · 최근 ' + D.window_days + '일';
    document.getElementById('sortText').textContent = state.tab === 'views' ? '조회수 순' : '평소 대비 배수 순';

    if(!arr.length){
      list.innerHTML = '<div class="empty">조건에 맞는 영상이 없어요.<br>필터를 바꾸거나 검색어를 지워 보세요.</div>';
      return;
    }
    var html = '';
    for(var i=0;i<arr.length;i++){
      var v = arr[i], rk = v[rankKey] || (i+1);
      var rkCls = rk === 1 ? 'top1' : rk === 2 ? 'top2' : rk === 3 ? 'top3' : '';
      var typeBadge = v.is_short === true
        ? '<span class="badge short">쇼츠</span>'
        : (v.is_short === false ? '<span class="badge video">일반</span>' : '');
      html +=
        '<article class="card">' +
          '<div class="rank ' + rkCls + '">' + rk + '</div>' +
          '<div class="thumb"><img loading="lazy" src="' + esc(v.thumbnail) + '" alt="" referrerpolicy="no-referrer" onerror="this.style.display=\'none\'"></div>' +
          '<div class="body">' +
            '<div class="badges">' +
              '<span class="badge ch">' + esc(v.channel) + '</span>' + typeBadge +
            '</div>' +
            '<h3 class="title"><a href="' + esc(v.url) + '" target="_blank" rel="noopener">' + esc(v.title) + '</a></h3>' +
            '<div class="stats">' +
              '<span class="v">' + fmtViews(v.views) + '회</span>' +
              (v.ratio != null ? '<span class="ratio ' + ratioClass(v.ratio) + '">평소 대비 ' + fmtRatio(v.ratio) + '</span>' : '') +
              '<span>' + fmtDate(v.published) + '</span>' +
            '</div>' +
          '</div>' +
        '</article>';
    }
    list.innerHTML = html;
  }

  document.querySelectorAll('.tab').forEach(function(b){
    b.addEventListener('click', function(){
      state.tab = b.dataset.tab;
      document.querySelectorAll('.tab').forEach(function(x){
        x.setAttribute('aria-selected', x === b ? 'true' : 'false');
      });
      document.getElementById('list').setAttribute('aria-labelledby', b.id);
      render();
      window.scrollTo({top:0, behavior:'smooth'});
    });
  });
  document.querySelectorAll('.chip').forEach(function(b){
    b.addEventListener('click', function(){
      state.type = b.dataset.type;
      document.querySelectorAll('.chip').forEach(function(x){
        x.setAttribute('aria-pressed', x === b ? 'true' : 'false');
      });
      render();
    });
  });
  var q = document.getElementById('q');
  q.addEventListener('input', function(){
    state.q = q.value;
    document.getElementById('searchWrap').classList.toggle('has-value', !!q.value);
    render();
  });
  document.getElementById('qClear').addEventListener('click', function(){
    q.value = ''; state.q = '';
    document.getElementById('searchWrap').classList.remove('has-value');
    q.focus(); render();
  });
  render();
})();
</script>
</body>
</html>
"""


def write_html(data: dict, repo: str) -> str:
    payload = json.dumps(data, ensure_ascii=False, separators=(",", ":")).replace("</", "<\\/")
    html = HTML_TEMPLATE.replace("__DATA__", payload).replace("__REPO__", repo)
    return html


# --------------------------------------------------------------------------- #
def main() -> int:
    ap = argparse.ArgumentParser(description="정부부처 유튜브 트렌드 수집기")
    ap.add_argument("--skip-shorts", action="store_true", help="쇼츠 판별 생략(빠른 테스트)")
    ap.add_argument("--repo", default="babsimgood-afk/gov-youtube-trending", help="GitHub 저장소 경로")
    args = ap.parse_args()

    channels = json.loads(CHANNELS_PATH.read_text(encoding="utf-8"))
    t0 = time.time()
    data = build_data(channels, skip_shorts=args.skip_shorts)

    tmp = DATA_PATH.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=1), encoding="utf-8")
    os.replace(tmp, DATA_PATH)

    tmp = HTML_PATH.with_suffix(".html.tmp")
    tmp.write_text(write_html(data, args.repo), encoding="utf-8")
    os.replace(tmp, HTML_PATH)

    log(f"완료: {len(data['top_views'])}/{len(data['top_surge'])}개 표시 목록 · "
        f"소요 {time.time()-t0:.1f}s")
    if data["top_views"]:
        v = data["top_views"][0]
        log(f"조회수 1위: [{v['channel']}] {v['title'][:50]} ({v['views']:,}회)")
    if data["top_surge"]:
        v = data["top_surge"][0]
        log(f"급상승 1위: [{v['channel']}] {v['title'][:50]} (평소 대비 {v['ratio']}배)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
