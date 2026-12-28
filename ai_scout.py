#!/usr/bin/env python3
"""
HUTAN v31 — Autonomous Free Weekly AI Web Hunter & Server Bank Curator (`ai_scout.py`)

Zero-cost, zero-intervention weekly AI agent that:
  1. Audits the existing server bank (`discovered_sources.json`, `data.json`, `freshness_state.json`)
     to detect weak protocols, stale sources, or regional gaps (Iran, US AI, EU Gaming).
  2. Uses FREE AI models in an automatic fallback cascade:
       a) GitHub Models (`https://models.github.ai/inference/chat/completions`) via built-in `GITHUB_TOKEN`
          (requires only `permissions: models: read` — 100% FREE, ZERO extra API keys!)
       b) Optional Google Gemini Free Tier (`GEMINI_API_KEY` — supports live Google Search Grounding!)
       c) Optional Groq Free Tier (`GROQ_API_KEY`)
       d) Deterministic multi-signal quality & security judge fallback (never crashes!)
  3. Actively hunts for NEW websites, subscription directories, GitHub/GitLab/Codeberg repos,
     Gists, raw feeds, and Telegram channels publishing fresh free V2Ray/Xray/VLESS/Trojan configs
     via DuckDuckGo web search + GitHub/GitLab/Codeberg APIs + recursive page link extraction.
  4. Runs REAL parallel TCP reachability & RTT probes (up to 35 configs per candidate site),
     security checks (blocks allowInsecure=1, private/bogon IPs, weak ciphers),
     and novelty checks (rejects copy-paste mirrors duplicating >80% of existing IPs).
  5. Submits real measured evidence to the AI for final verdict (`APPROVE`/`REJECT`, category,
     confidence 0..100, Persian reasoning `reason_fa`) and prunes dead/stale sources.
  6. Automatically commits approved websites/feeds to `discovered_sources.json` and writes
     a full Persian + JSON audit trail to `ai_scout_report.json` with ZERO creator intervention!
"""

import base64
import datetime
import html
import json
import os
import random
import re
import socket
import statistics
import time
import urllib.parse
import urllib.request
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor

NOW = time.time()
TODAY_ISO = datetime.datetime.fromtimestamp(NOW, tz=datetime.timezone.utc).strftime("%Y-%m-%d")
MONTH_YEAR = datetime.datetime.fromtimestamp(NOW, tz=datetime.timezone.utc).strftime("%B %Y")

GH_TOKEN = os.environ.get("GITHUB_TOKEN", "").strip()
GEMINI_API_KEY = os.environ.get("GEMINI_API_KEY", "").strip()
GROQ_API_KEY = os.environ.get("GROQ_API_KEY", "").strip()
WORKER_AI_URL = os.environ.get("WORKER_URL", "").strip().rstrip("/")
FOCUS_TOPIC = os.environ.get("AI_FOCUS", "").strip() or (
    "fresh free VLESS Reality, XHTTP, gRPC, Trojan, and V2Ray subscription websites "
    "for Iran (MCI/Irancell), United States (AI), and Europe low-ping gaming"
)

MIN_SECURE_CONFIGS = int(os.environ.get("AI_MIN_CONFIGS", "12"))
MIN_ALIVE_RATE = float(os.environ.get("AI_MIN_ALIVE_RATE", "0.22"))  # >=22% real TCP reachable
MIN_UNIQUE_SUBNETS = int(os.environ.get("AI_MIN_SUBNETS", "3"))
MIN_NOVELTY_RATIO = float(os.environ.get("AI_MIN_NOVELTY", "0.20"))  # >=20% genuinely new endpoints
MIN_AI_CONFIDENCE = int(os.environ.get("AI_MIN_CONFIDENCE", "65"))
MAX_APPROVE_PER_RUN = int(os.environ.get("AI_MAX_APPROVE", "22"))

DISCOVERY_FILE = "discovered_sources.json"
REPORT_FILE = "ai_scout_report.json"

GITHUB_MODELS = [
    "openai/gpt-4o-mini",
    "meta/llama-3.3-70b-instruct",
    "meta/meta-llama-3.1-8b-instruct",
    "mistral-ai/ministral-3b",
    "microsoft/phi-4-mini-instruct",
]

SUB_DIR_HINTS = ("sub", "subs", "subscriptions", "output", "configs", "splitted", "protocols", "iran", "v2ray", "xray", "share")
COMMON_FILES = [
    "All_Configs_Sub.txt", "sub.txt", "vless.txt", "trojan.txt", "mix.txt",
    "configs.txt", "sub_merge.txt", "Sub1.txt", "iran.txt", "US.txt",
]


def http_get(url, headers=None, timeout=12, max_bytes=2_000_000):
    try:
        hdrs = {
            "User-Agent": "Mozilla/5.0 (X11; Linux x86_64) HUTAN-AIScout/31",
            "Accept-Language": "en-US,en;q=0.9",
            "Cache-Control": "no-cache",
        }
        if headers:
            hdrs.update(headers)
        req = urllib.request.Request(url, headers=hdrs)
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.read(max_bytes).decode("utf-8", errors="ignore")
    except Exception:
        return ""


def http_post_json(url, payload, headers=None, timeout=35):
    try:
        hdrs = {
            "Content-Type": "application/json",
            "User-Agent": "HUTAN-AIScout/31",
        }
        if headers:
            hdrs.update(headers)
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        req = urllib.request.Request(url, data=data, headers=hdrs, method="POST")
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, r.read(1_500_000).decode("utf-8", errors="ignore")
    except urllib.error.HTTPError as e:
        try:
            err_body = e.read().decode("utf-8", errors="ignore")
        except Exception:
            err_body = ""
        return e.code, err_body
    except Exception as e:
        return 0, str(e)


def extract_json_block(text):
    s = (text or "").strip()
    if not s:
        return None
    try:
        return json.loads(s)
    except Exception:
        pass
    m = re.search(r"```(?:json)?\s*([\s\S]*?)```", s, re.IGNORECASE)
    if m:
        try:
            return json.loads(m.group(1).strip())
        except Exception:
            pass
    m2 = re.search(r"\{[\s\S]*\}", s)
    if m2:
        try:
            return json.loads(m2.group(0))
        except Exception:
            pass
    return None


def call_free_ai(system_prompt, user_prompt, use_google_search=False):
    """Calls FREE AI models in priority order: GitHub Models -> Gemini Free -> Groq Free -> None."""
    # 1) Optional Google Gemini Free Tier (prioritized when Google Search Grounding is requested!)
    if GEMINI_API_KEY and use_google_search:
        body = {
            "contents": [{"role": "user", "parts": [{"text": f"{system_prompt}\n\n{user_prompt}"}]}],
            "tools": [{"google_search": {}}],
            "generationConfig": {"temperature": 0.25},
        }
        st, txt = http_post_json(
            f"https://generativelanguage.googleapis.com/v1beta/models/gemini-2.5-flash:generateContent?key={urllib.parse.quote(GEMINI_API_KEY)}",
            body,
            timeout=40,
        )
        if st == 200:
            try:
                j = json.loads(txt)
                parts = j["candidates"][0]["content"]["parts"]
                content = "\n".join(p.get("text", "") for p in parts if isinstance(p, dict))
                parsed = extract_json_block(content)
                if parsed is not None:
                    return "Gemini:2.5-flash+GoogleSearch", parsed
            except Exception:
                pass

    # 2) GitHub Models (100% FREE with built-in GITHUB_TOKEN + `models: read`, ZERO extra API keys!)
    if GH_TOKEN:
        gh_hdrs = {
            "Accept": "application/vnd.github+json",
            "Authorization": f"Bearer {GH_TOKEN}",
            "X-GitHub-Api-Version": "2022-11-28",
        }
        for model_id in GITHUB_MODELS:
            st, txt = http_post_json(
                "https://models.github.ai/inference/chat/completions",
                {
                    "model": model_id,
                    "messages": [
                        {"role": "system", "content": system_prompt},
                        {"role": "user", "content": user_prompt[:14000]},
                    ],
                    "temperature": 0.2,
                    "max_tokens": 1600,
                },
                headers=gh_hdrs,
                timeout=40,
            )
            if st == 200:
                try:
                    j = json.loads(txt)
                    content = j["choices"][0]["message"]["content"]
                    parsed = extract_json_block(content)
                    if parsed is not None:
                        return f"GitHubModels:{model_id}", parsed
                except Exception:
                    pass
            elif st == 403:
                print(f"[AI] GitHub Models 403 on {model_id} (ensure `models: read` permission in workflow).")
                break

    # 3) Google Gemini Free Tier (standard JSON mode)
    if GEMINI_API_KEY:
        body = {
            "contents": [{"role": "user", "parts": [{"text": f"{system_prompt}\n\n{user_prompt[:18000]}"}]}],
            "generationConfig": {"temperature": 0.2, "responseMimeType": "application/json"},
        }
        st, txt = http_post_json(
            f"https://generativelanguage.googleapis.com/v1beta/models/gemini-2.5-flash:generateContent?key={urllib.parse.quote(GEMINI_API_KEY)}",
            body,
            timeout=40,
        )
        if st == 200:
            try:
                j = json.loads(txt)
                parts = j["candidates"][0]["content"]["parts"]
                content = "\n".join(p.get("text", "") for p in parts if isinstance(p, dict))
                parsed = extract_json_block(content)
                if parsed is not None:
                    return "Gemini:2.5-flash", parsed
            except Exception:
                pass

    # 4) Optional Groq Free Tier
    if GROQ_API_KEY:
        st, txt = http_post_json(
            "https://api.groq.com/openai/v1/chat/completions",
            {
                "model": "llama-3.3-70b-versatile",
                "messages": [
                    {"role": "system", "content": system_prompt},
                    {"role": "user", "content": user_prompt[:14000]},
                ],
                "temperature": 0.2,
                "max_tokens": 1600,
            },
            headers={"Authorization": f"Bearer {GROQ_API_KEY}"},
            timeout=35,
        )
        if st == 200:
            try:
                j = json.loads(txt)
                content = j["choices"][0]["message"]["content"]
                parsed = extract_json_block(content)
                if parsed is not None:
                    return "Groq:llama-3.3-70b-versatile", parsed
            except Exception:
                pass

    return "heuristic-fallback", None


def b64_dec(s):
    s = s.strip().replace("-", "+").replace("_", "/")
    return base64.b64decode(s + "=" * (-len(s) % 4)).decode("utf-8", "ignore")


def extract_uris(text):
    if text and "://" not in text and 24 <= len(text) <= 2_500_000:
        try:
            dec = b64_dec("".join(text.split()))
            if "://" in dec:
                text = dec
        except Exception:
            return []
    found = re.findall(r"""(?<![\w-])(?:vless|vmess|trojan|ss)://[^\s"'<>`\u200b-\u200f]+""", text or "")
    return [c.rstrip(".,;)]`") for c in found]


def is_private_or_bogon(host):
    h = (host or "").strip().lower()
    if not h or h in ("localhost", "0.0.0.0") or h.endswith((".local", ".lan", ".internal")):
        return True
    if re.match(r"^(127\.|10\.|0\.|169\.254\.|192\.168\.|172\.(1[6-9]|2\d|3[01])\.|100\.(6[4-9]|[7-9]\d|1[01]\d|12[0-7])\.)", h):
        return True
    return False


def endpoint_of(uri):
    try:
        if uri.startswith("vmess://"):
            j = json.loads(b64_dec(uri[8:].split("#")[0].split("?")[0]))
            host = str(j["add"]).strip("[]").lower()
            port = int(j["port"])
            return None if is_private_or_bogon(host) else (host, port)
        u = urllib.parse.urlsplit(uri)
        if u.hostname and u.port:
            host = u.hostname.lower()
            return None if is_private_or_bogon(host) else (host, int(u.port))
    except Exception:
        pass
    return None


def is_secure(uri):
    try:
        if uri.startswith("vmess://"):
            j = json.loads(b64_dec(uri[8:].split("#")[0].split("?")[0]))
            if int(j.get("aid") or 0) > 0 or str(j.get("insecure", "0")).lower() in ("1", "true"):
                return False
            return j.get("scy") not in ("none", "zero")
        u = urllib.parse.urlsplit(uri)
        q = dict(urllib.parse.parse_qsl(u.query))
        if any(q.get(k, "").lower() in ("1", "true") for k in ("allowInsecure", "insecure")):
            return False
        if uri.startswith("ss://"):
            user = urllib.parse.unquote(u.netloc.rsplit("@", 1)[0])
            method = (user if ":" in user else b64_dec(user)).split(":")[0].lower()
            return "gcm" in method or "poly1305" in method or method.startswith("2022-")
        sec = q.get("security", "tls" if uri.startswith("trojan://") else "none")
        return sec in ("tls", "reality") or (uri.startswith("vless://") and q.get("encryption", "none") != "none")
    except Exception:
        return False


def classify_proto(uri):
    low = uri.lower()
    if low.startswith("vless://"):
        if "security=reality" in low:
            return "vless_reality"
        if "type=xhttp" in low or "type=splithttp" in low:
            return "vless_xhttp"
        if "type=grpc" in low:
            return "vless_grpc"
        if "type=ws" in low or "type=httpupgrade" in low:
            return "vless_ws"
        return "vless_other"
    if low.startswith("trojan://"):
        return "trojan"
    if low.startswith("vmess://"):
        return "vmess"
    if low.startswith("ss://"):
        return "ss"
    return "other"


def subnet24(host):
    if re.match(r"^\d{1,3}(\.\d{1,3}){3}$", host):
        p = host.split(".")
        return f"{p[0]}.{p[1]}.{p[2]}"
    p = host.split(".")
    return ".".join(p[-2:]) if len(p) >= 2 else host


def tcp_probe_rtt(uri, timeout=1.5):
    ep = endpoint_of(uri)
    if not ep:
        return None
    t0 = time.monotonic()
    try:
        with socket.create_connection(ep, timeout=timeout):
            return (time.monotonic() - t0) * 1000.0
    except Exception:
        return None


def search_duckduckgo_links(query):
    """Free zero-key DuckDuckGo HTML search to discover websites, blogs, raw lists & repos."""
    url = f"https://html.duckduckgo.com/html/?q={urllib.parse.quote_plus(query)}"
    page = http_get(url, timeout=12)
    if not page:
        return []
    links = []
    # Extract both direct hrefs and uddg redirects
    for m in re.findall(r'uddg=([^"&]+)', page):
        u = urllib.parse.unquote(m)
        if u.startswith("https://"):
            links.append(u)
    for m in re.findall(r'href="(https://[^"]+)"', page):
        if "duckduckgo.com" not in m:
            links.append(html.unescape(m))
    return list(dict.fromkeys(links))[:12]


def normalize_to_raw_candidates(url):
    """Converts GitHub/GitLab/Codeberg web page URLs into direct raw subscription candidates."""
    out = []
    # GitHub blob -> raw
    m = re.match(r"https://github\.com/([^/]+)/([^/]+)/blob/([^/]+)/(.+)", url)
    if m:
        out.append(f"https://raw.githubusercontent.com/{m.group(1)}/{m.group(2)}/{m.group(3)}/{m.group(4)}")
        return out
    # GitHub repo root -> inspect via API later
    if re.match(r"https://github\.com/([^/]+)/([^/]+)/?$", url):
        out.append(url.rstrip("/"))
        return out
    # Direct raw / website page
    if url.startswith("https://"):
        out.append(url)
    return out


def github_repo_files(full_name, branch="main"):
    hdrs = {"Accept": "application/vnd.github+json"}
    if GH_TOKEN:
        hdrs["Authorization"] = f"Bearer {GH_TOKEN}"
    found = []

    def scan_dir(subpath=""):
        raw = http_get(f"https://api.github.com/repos/{full_name}/contents/{subpath}".rstrip("/"), headers=hdrs, timeout=9)
        if not raw:
            return [], []
        try:
            arr = json.loads(raw)
            if not isinstance(arr, list):
                return [], []
            files, dirs = [], []
            for e in arr:
                nm = str(e.get("name", ""))
                low = nm.lower()
                p = str(e.get("path", nm))
                if e.get("type") == "file":
                    if (low.endswith((".txt", ".sub")) or any(k in low for k in ("sub", "vless", "mix", "config", "v2ray"))) and \
                       low not in ("readme.md", "license", "license.txt", "requirements.txt", "sources.txt", "package.json"):
                        files.append(p)
                elif e.get("type") == "dir" and any(h in low for h in SUB_DIR_HINTS):
                    dirs.append(p)
            return files, dirs
        except Exception:
            return [], []

    rf, sds = scan_dir("")
    found.extend(rf[:4])
    for sd in sds[:2]:
        sf, _ = scan_dir(sd)
        found.extend(sf[:3])
    if not found:
        found = COMMON_FILES[:4]
    return [f"https://raw.githubusercontent.com/{full_name}/{branch}/{p}" for p in dict.fromkeys(found)][:6]


def inspect_and_probe_candidate(url, source_origin, existing_eps):
    """Downloads a candidate website/feed, extracts embedded links if HTML, checks security, novelty, and live TCP RTT!"""
    body = http_get(url, timeout=12)
    if not body or len(body) < 40:
        return None, []

    extra_links = []
    if "<html" in body[:500].lower() or "<a " in body[:2000].lower():
        # Harvest embedded raw subscription URLs or Telegram channels from website/blog pages!
        for raw_u in re.findall(r"https://(?:raw\.githubusercontent\.com|gitlab\.com|codeberg\.org|gist\.githubusercontent\.com)[^\s\"'<>`]+", body):
            clean = raw_u.rstrip(".,;)]`")
            if any(k in clean.lower() for k in ("sub", "vless", "v2ray", "mix", "config", ".txt")):
                extra_links.append(clean)

    uris = extract_uris(html.unescape(body))
    if len(uris) < MIN_SECURE_CONFIGS:
        return None, list(dict.fromkeys(extra_links))[:6]

    secure_uris = []
    seen_ep = set()
    subnets = set()
    protos = defaultdict(int)
    novel_count = 0
    us_hits = 0
    eu_hits = 0

    for u in uris[:500]:
        ep = endpoint_of(u)
        if not ep or ep in seen_ep:
            continue
        seen_ep.add(ep)
        if not is_secure(u):
            continue
        secure_uris.append(u)
        subnets.add(subnet24(ep[0]))
        protos[classify_proto(u)] += 1
        if ep not in existing_eps:
            novel_count += 1
        frag = urllib.parse.unquote(u.split("#", 1)[1]).lower() if "#" in u else ""
        if re.search(r"🇺🇸|\b(?:us|usa|virginia|california|texas|ashburn|dallas|new york)\b", frag):
            us_hits += 1
        if re.search(r"🇩🇪|🇳🇱|🇫🇮|🇹🇷|🇫🇷|\b(?:de|nl|fi|tr|fr|germany|netherlands|finland|frankfurt)\b", frag):
            eu_hits += 1

    if len(secure_uris) < MIN_SECURE_CONFIGS or len(subnets) < MIN_UNIQUE_SUBNETS:
        return None, list(dict.fromkeys(extra_links))[:6]

    novelty_ratio = round(novel_count / float(len(secure_uris)), 3)
    secure_ratio = round(len(secure_uris) / float(max(1, len(seen_ep))), 3)

    # Real parallel TCP probe on up to 35 random secure configs!
    sample = secure_uris if len(secure_uris) <= 35 else random.sample(secure_uris, 35)
    with ThreadPoolExecutor(35) as ex:
        rtts = [r for r in ex.map(tcp_probe_rtt, sample) if r is not None]

    alive_rate = round(len(rtts) / float(max(1, len(sample))), 3)
    median_rtt = int(statistics.median(rtts)) if rtts else 9999

    dossier = {
        "url": url,
        "origin": source_origin[:120],
        "total_extracted": len(uris),
        "secure_count": len(secure_uris),
        "secure_ratio": secure_ratio,
        "unique_subnets_24": len(subnets),
        "novelty_ratio": novelty_ratio,
        "probed_sample": len(sample),
        "alive_count": len(rtts),
        "alive_rate": alive_rate,
        "median_rtt_ms": median_rtt,
        "protocols": dict(protos),
        "us_hints": us_hits,
        "eu_hints": eu_hits,
    }
    return dossier, list(dict.fromkeys(extra_links))[:6]


def heuristic_judge(dossier):
    score = 35
    if dossier["secure_count"] >= 30: score += 15
    elif dossier["secure_count"] >= MIN_SECURE_CONFIGS: score += 8
    if dossier["alive_rate"] >= 0.45: score += 20
    elif dossier["alive_rate"] >= MIN_ALIVE_RATE: score += 12
    if dossier["median_rtt_ms"] <= 220: score += 12
    elif dossier["median_rtt_ms"] <= 450: score += 6
    if dossier["novelty_ratio"] >= 0.45: score += 12
    elif dossier["novelty_ratio"] >= MIN_NOVELTY_RATIO: score += 6
    if dossier["protocols"].get("vless_reality", 0) + dossier["protocols"].get("vless_xhttp", 0) >= 3:
        score += 8
    score = min(98, score)
    ok = (
        dossier["secure_count"] >= MIN_SECURE_CONFIGS
        and dossier["alive_rate"] >= MIN_ALIVE_RATE
        and dossier["unique_subnets_24"] >= MIN_UNIQUE_SUBNETS
        and dossier["novelty_ratio"] >= MIN_NOVELTY_RATIO
        and score >= MIN_AI_CONFIDENCE
    )
    low = f"{dossier['url']} {dossier['origin']}".lower()
    if any(k in low for k in ("iran", "mci", "irancell", "mtn", "rightel")):
        cat = "iran"
    elif "/us" in low or "united_states" in low or dossier["us_hints"] >= max(6, dossier["secure_count"] * 0.4):
        cat = "us"
    elif any(k in low for k in ("gaming", "fast", "/de", "/nl", "/fi")) or dossier["eu_hints"] >= max(6, dossier["secure_count"] * 0.4):
        cat = "gaming"
    else:
        cat = "general"

    return {
        "url": dossier["url"],
        "decision": "APPROVE" if ok else "REJECT",
        "category": cat,
        "confidence": score,
        "reason_fa": (
            f"تایید شد: {dossier['secure_count']} کانفیگ امن، نرخ زنده {int(dossier['alive_rate']*100)}٪ (میانه {dossier['median_rtt_ms']}ms)، "
            f"تنوع {dossier['unique_subnets_24']} زیرشبکه و {int(dossier['novelty_ratio']*100)}٪ سرور جدید."
            if ok else
            f"رد شد: نرخ زنده ({int(dossier['alive_rate']*100)}٪) یا درصد سرور جدید ({int(dossier['novelty_ratio']*100)}٪) زیر استاندارد بود."
        ),
    }


def main():
    print(f"=== [HUTAN v31 Autonomous Free AI Scout] Starting weekly hunt ({TODAY_ISO}) ===")

    disc = {"last_scan": 0, "scan_cycle": 0, "urls": {}, "channels": {}, "source_scores": {}}
    if os.path.exists(DISCOVERY_FILE):
        try:
            with open(DISCOVERY_FILE, encoding="utf-8") as f:
                loaded = json.load(f)
                if isinstance(loaded, dict):
                    disc.update(loaded)
        except Exception:
            pass
    disc.setdefault("urls", {})
    disc.setdefault("channels", {})
    disc.setdefault("source_scores", {})

    existing_eps = set()
    if os.path.exists("data.json"):
        try:
            with open("data.json", encoding="utf-8") as f:
                prev_data = json.load(f)
            for k in ("fast_lane", "recent", "gaming", "backup_1000"):
                for u in prev_data.get(k, []):
                    ep = endpoint_of(u)
                    if ep:
                        existing_eps.add(ep)
        except Exception:
            pass

    # Sync Worker AI-approved sources if WORKER_URL is configured
    if WORKER_AI_URL.startswith("https://"):
        w_raw = http_get(f"{WORKER_AI_URL}/ai-sources", timeout=10)
        if w_raw:
            try:
                w_doc = json.loads(w_raw)
                for item in w_doc.get("sources", []):
                    su = str(item.get("url", "")).strip()
                    if su.startswith("https://") and su not in disc["urls"]:
                        disc["urls"][su] = {
                            "repo": "cloudflare_worker_ai",
                            "found": int(item.get("secureCount", 20)),
                            "added_at": int(NOW),
                            "last_ok": int(NOW),
                            "fails": 0,
                            "score": max(65.0, float(item.get("confidence", 75))),
                            "category": str(item.get("category", "general")).lower(),
                            "added_by": "worker_ai_sync",
                        }
                for ch in w_doc.get("channels", []):
                    ch_c = str(ch or "").strip().lstrip("@")
                    if ch_c and ch_c not in disc["channels"]:
                        disc["channels"][ch_c] = {"found": 15, "added_at": int(NOW), "last_ok": int(NOW), "fails": 0, "score": 70.0}
            except Exception:
                pass

    # Rolling health re-check of up to 12 oldest existing sources (auto-heals dead sources)
    oldest_existing = sorted(disc["urls"].items(), key=lambda kv: kv[1].get("last_ok", 0))[:12]
    for old_u, old_meta in oldest_existing:
        body_chk = http_get(old_u, timeout=9)
        found_chk = extract_uris(body_chk) if body_chk else []
        if len(found_chk) >= 5:
            old_meta["fails"] = 0
            old_meta["found"] = len(found_chk)
            old_meta["last_ok"] = int(NOW)
        else:
            old_meta["fails"] = int(old_meta.get("fails", 0)) + 1

    existing_urls = set(disc["urls"].keys())
    print(f"[Audit] Existing discovered URLs: {len(existing_urls)} | Known endpoints in data.json: {len(existing_eps)}")

    # ------------------------------------------------------------------
    # STEP 1: Ask Free AI to plan this week's web & repository hunt!
    # ------------------------------------------------------------------
    since_14d = datetime.datetime.fromtimestamp(NOW - 14 * 86400, tz=datetime.timezone.utc).strftime("%Y-%m-%d")
    plan_sys = "You are an autonomous network infrastructure discovery AI. Always respond ONLY with strict valid JSON."
    plan_usr = f"""Today is {TODAY_ISO} ({MONTH_YEAR}).
We run an automated free VPN config bank ({len(existing_urls)} discovered feeds, {len(existing_eps)} active endpoints).
Mission focus: {FOCUS_TOPIC}.
Generate fresh, diverse search queries to discover NEW active websites, GitHub/GitLab/Codeberg repositories, and public config directories updated recently.
Return ONLY valid JSON:
{{
  "web_queries": ["q1", "q2", "q3"],
  "github_queries": ["gq1", "gq2", "gq3"],
  "gitlab_queries": ["gl1", "gl2"],
  "suggested_urls": ["optional direct https:// raw or site URLs if you know genuinely active public ones"]
}}"""

    plan_model, plan_json = call_free_ai(plan_sys, plan_usr, use_google_search=bool(GEMINI_API_KEY))
    print(f"[AI Plan] Model used: {plan_model}")

    web_queries = [str(x).strip() for x in (plan_json or {}).get("web_queries", []) if str(x).strip()][:4]
    gh_queries = [str(x).strip() for x in (plan_json or {}).get("github_queries", []) if str(x).strip()][:4]
    gl_queries = [str(x).strip() for x in (plan_json or {}).get("gitlab_queries", []) if str(x).strip()][:2]
    ai_suggested = [str(x).strip() for x in (plan_json or {}).get("suggested_urls", []) if str(x).strip().startswith("https://")][:8]

    if not web_queries:
        web_queries = [
            f"free vless reality subscription txt {MONTH_YEAR}",
            "github v2ray configs sub.txt iran reality",
            "free xray xhttp trojan configs raw txt",
        ]
    if not gh_queries:
        gh_queries = ["vless reality sub", "v2ray configs iran", "xray free configs"]
    if not gl_queries:
        gl_queries = ["v2ray", "vless"]

    # ------------------------------------------------------------------
    # STEP 2: Multi-Vector Active Web, GitHub, GitLab & Codeberg Crawl
    # ------------------------------------------------------------------
    candidate_pool = []  # list of (url, origin)
    seen_candidates = set(existing_urls)

    def add_cand(u, origin):
        if u and u.startswith("https://") and u not in seen_candidates:
            seen_candidates.add(u)
            candidate_pool.append((u, origin))

    for su in ai_suggested:
        for nu in normalize_to_raw_candidates(su):
            add_cand(nu, "ai_direct_suggestion")

    # A) DuckDuckGo Web Search (discovers independent websites, blogs, gists & new repos!)
    for wq in web_queries:
        print(f"[WebSearch] DuckDuckGo: {wq}")
        for link in search_duckduckgo_links(wq):
            m_gh = re.match(r"https://github\.com/([^/]+)/([^/]+)/?$", link)
            if m_gh:
                for raw_u in github_repo_files(f"{m_gh.group(1)}/{m_gh.group(2)}"):
                    add_cand(raw_u, f"ddg_gh:{m_gh.group(1)}/{m_gh.group(2)}")
            else:
                for nu in normalize_to_raw_candidates(link):
                    add_cand(nu, f"ddg_web:{wq[:40]}")

    # B) GitHub Repository Search (updated in last 14 days)
    gh_hdrs = {"Accept": "application/vnd.github+json"}
    if GH_TOKEN:
        gh_hdrs["Authorization"] = f"Bearer {GH_TOKEN}"
    known_repos = set()
    for gq in gh_queries:
        q_enc = urllib.parse.quote(f"{gq} pushed:>{since_14d}")
        raw = http_get(f"https://api.github.com/search/repositories?q={q_enc}&sort=updated&order=desc&per_page=10", headers=gh_hdrs, timeout=12)
        if not raw:
            continue
        try:
            for r in json.loads(raw).get("items", [])[:8]:
                full = r.get("full_name", "")
                br = r.get("default_branch", "main")
                if not full or r.get("archived") or full in known_repos:
                    continue
                known_repos.add(full)
                desc = (r.get("description") or "")[:60]
                for raw_u in github_repo_files(full, br):
                    add_cand(raw_u, f"github:{full} ({r.get('stargazers_count', 0)}★) {desc}")
        except Exception:
            pass

    # C) GitLab Public Projects
    for glq in gl_queries:
        raw = http_get(f"https://gitlab.com/api/v4/projects?search={urllib.parse.quote(glq)}&order_by=last_activity_at&sort=desc&per_page=8", timeout=12)
        if not raw:
            continue
        try:
            items = json.loads(raw)
            if isinstance(items, list):
                for p in items[:6]:
                    pp = p.get("path_with_namespace", "")
                    br = p.get("default_branch", "main") or "main"
                    if not pp:
                        continue
                    for fn in ("sub.txt", "All_Configs_Sub.txt", "vless.txt", "configs.txt"):
                        add_cand(f"https://gitlab.com/{pp}/-/raw/{br}/{fn}", f"gitlab:{pp}")
        except Exception:
            pass

    # D) Codeberg Public Repositories
    cb_raw = http_get("https://codeberg.org/api/v1/repos/search?q=v2ray&sort=updated&limit=8", timeout=10)
    if cb_raw:
        try:
            for r in json.loads(cb_raw).get("data", [])[:6]:
                full = r.get("full_name", "")
                br = r.get("default_branch", "main") or "main"
                if full:
                    for fn in ("sub.txt", "vless.txt", "configs.txt"):
                        add_cand(f"https://codeberg.org/{full}/raw/branch/{br}/{fn}", f"codeberg:{full}")
        except Exception:
            pass

    # E) Public Telegram Channel Graph Mining (discovers fresh channels + raw sub URLs!)
    seen_ch = {c.lower() for c in disc["channels"].keys()}
    for tg_seed in ("vlessconfig", "v2ray_configs_pool", "configshub", "Reality_V2ray", "v2ray_free_conf"):
        tg_body = html.unescape(http_get(f"https://t.me/s/{tg_seed}", timeout=9))
        if not tg_body:
            continue
        for ru in re.findall(r"""https://(?:raw\.githubusercontent\.com|gitlab\.com|codeberg\.org|gist\.githubusercontent\.com)[^\s"'<>`]+""", tg_body):
            clean_ru = ru.rstrip(".,;)]`")
            if any(k in clean_ru.lower() for k in ("sub", "vless", "v2ray", "mix", "config", ".txt")):
                add_cand(clean_ru, f"tg_mined:{tg_seed}")
        for ch_m in re.findall(r"https?://t\.me/(?:s/)?([A-Za-z0-9_]{5,32})", tg_body)[:12]:
            low_ch = ch_m.lower()
            if low_ch not in seen_ch and any(kw in low_ch for kw in ("v2ray", "vpn", "vless", "config", "xray", "reality", "sub", "free")):
                seen_ch.add(low_ch)
                ch_html = html.unescape(http_get(f"https://t.me/s/{ch_m}", timeout=8))
                ch_uris = extract_uris(ch_html)
                if len(ch_uris) >= 6:
                    disc["channels"][ch_m] = {"found": len(ch_uris), "added_at": int(NOW), "last_ok": int(NOW), "fails": 0, "score": 70.0}

    # F) GitHub Public Gists Mining (unblocked fresh configs)
    gist_raw = http_get("https://api.github.com/gists/public?per_page=30", headers=gh_hdrs, timeout=10)
    if gist_raw:
        try:
            for g in json.loads(gist_raw):
                desc = (g.get("description") or "").lower()
                files = g.get("files") or {}
                for fn, fm in files.items():
                    if any(k in f"{desc} {fn.lower()}" for k in ("vless", "v2ray", "xray", "trojan", "vmess")):
                        ru = fm.get("raw_url", "")
                        if ru:
                            add_cand(ru, f"gist:{fn[:40]}")
        except Exception:
            pass

    print(f"[Hunter] Total new candidate URLs gathered: {len(candidate_pool)}")

    # ------------------------------------------------------------------
    # STEP 3: Download, Security-Filter & Real TCP-Probe Candidates
    # ------------------------------------------------------------------
    dossiers = []
    discovered_sub_links = []
    random.shuffle(candidate_pool)

    for url, origin in candidate_pool[:48]:
        d, extras = inspect_and_probe_candidate(url, origin, existing_eps)
        if d:
            dossiers.append(d)
            print(f"  [Probe OK] {url[:72]} -> {d['secure_count']} sec | {int(d['alive_rate']*100)}% alive | {d['median_rtt_ms']}ms | {int(d['novelty_ratio']*100)}% novel")
        for ex_u in extras:
            if ex_u not in seen_candidates:
                seen_candidates.add(ex_u)
                discovered_sub_links.append((ex_u, f"mined_from:{origin[:40]}"))
        if len(dossiers) >= 24:
            break

    # Also probe embedded raw subscription links extracted from websites/blogs
    for url, origin in discovered_sub_links[:12]:
        if len(dossiers) >= 30:
            break
        d, _ = inspect_and_probe_candidate(url, origin, existing_eps)
        if d:
            dossiers.append(d)
            print(f"  [Mined OK] {url[:72]} -> {d['secure_count']} sec | {int(d['alive_rate']*100)}% alive | {d['median_rtt_ms']}ms")

    print(f"[Verifier] Candidates passing initial extraction & probe: {len(dossiers)}")

    # ------------------------------------------------------------------
    # STEP 4: AI Final Judgment ("صلاحدید هوش مصنوعی") + Dead-Source Audit
    # ------------------------------------------------------------------
    verdicts = []
    judge_model = plan_model
    if dossiers:
        # Sort best technical candidates first so LLM focuses on top 20
        dossiers.sort(key=lambda x: -(x["alive_rate"] * 50 + x["novelty_ratio"] * 30 + min(20, x["unique_subnets_24"])))
        top_for_ai = dossiers[:20]

        judge_sys = (
            "You are an elite cybersecurity & proxy network quality auditor for HUTAN VPN. "
            "You evaluate candidate free config feeds using REAL measured TCP probe telemetry and decide whether "
            "each site is trustworthy, fast, novel, and safe enough to add automatically to the production server bank. "
            "Always return STRICT valid JSON."
        )
        judge_usr = f"""Review these {len(top_for_ai)} real-world probed candidate feeds.
Approval Guidelines:
1. APPROVE only high-value feeds with strong alive_rate (>= {MIN_ALIVE_RATE}), reasonable median_rtt_ms (< 600ms preferred),
   good unique_subnets_24 (>= {MIN_UNIQUE_SUBNETS}), real novelty_ratio (>= {MIN_NOVELTY_RATIO}), and secure modern transports
   (bonus for vless_reality, vless_xhttp, vless_grpc, trojan).
2. REJECT spam mirrors, mostly dead feeds, low-novelty clones, or suspicious low-security feeds.
3. Classify each feed into category: "iran", "us", "gaming", or "general".
4. Give a concise Persian explanation (`reason_fa`) for each verdict.

Candidates Telemetry JSON:
{json.dumps(top_for_ai, ensure_ascii=False)}

Return ONLY valid JSON:
{{"verdicts": [{{"url": "...", "decision": "APPROVE"|"REJECT", "category": "iran"|"us"|"gaming"|"general", "confidence": 0-100, "reason_fa": "..."}}]}}"""

        jm, jres = call_free_ai(judge_sys, judge_usr, use_google_search=False)
        if jres and isinstance(jres.get("verdicts"), list):
            judge_model = jm
            verdicts = jres["verdicts"]
        else:
            judge_model = "heuristic-fallback"
            verdicts = [heuristic_judge(d) for d in top_for_ai]

    # ------------------------------------------------------------------
    # STEP 5: Enforce Hard Technical Floor + Commit Approved Sites Automatically!
    # ------------------------------------------------------------------
    by_url = {d["url"]: d for d in dossiers}
    approved_list = []
    rejected_list = []

    for v in verdicts:
        u = str(v.get("url", "")).strip()
        d = by_url.get(u)
        if not d:
            continue
        dec = str(v.get("decision", "")).upper()
        conf = max(0, min(100, int(v.get("confidence", 0) or 0)))
        cat = str(v.get("category", "general")).lower()
        if cat not in ("iran", "us", "gaming", "general"):
            cat = "general"
        reason_fa = str(v.get("reason_fa", "")).strip()[:240] or "ارزیابی خودکار هوش مصنوعی"

        hard_ok = (
            d["secure_count"] >= MIN_SECURE_CONFIGS
            and d["alive_rate"] >= MIN_ALIVE_RATE
            and d["unique_subnets_24"] >= MIN_UNIQUE_SUBNETS
            and d["novelty_ratio"] >= MIN_NOVELTY_RATIO
        )
        if dec == "APPROVE" and conf >= MIN_AI_CONFIDENCE and hard_ok and len(approved_list) < MAX_APPROVE_PER_RUN:
            disc["urls"][u] = {
                "repo": d["origin"],
                "found": d["secure_count"],
                "added_at": int(NOW),
                "last_ok": int(NOW),
                "fails": 0,
                "score": round(max(65.0, min(98.0, conf * 0.6 + d["alive_rate"] * 40.0)), 1),
                "category": cat,
                "added_by": f"ai_scout_v31 ({judge_model})",
                "ai_confidence": conf,
                "ai_reason_fa": reason_fa,
                "alive_rate": d["alive_rate"],
                "median_rtt_ms": d["median_rtt_ms"],
            }
            approved_list.append({
                "url": u, "category": cat, "confidence": conf,
                "secure_count": d["secure_count"], "alive_rate": d["alive_rate"],
                "median_rtt_ms": d["median_rtt_ms"], "reason_fa": reason_fa,
            })
            print(f"  ✅ APPROVED [{cat}] ({conf}%): {u} — {reason_fa}")
        else:
            rejected_list.append({
                "url": u, "confidence": conf, "alive_rate": d["alive_rate"],
                "reason_fa": reason_fa if hard_ok else f"رد خودکار (حداقل استاندارد فنی احراز نشد: زنده {int(d['alive_rate']*100)}٪، جدید {int(d['novelty_ratio']*100)}٪)",
            })

    # Prune dead/chronically low-score sources (>3 fails or score < 18 after 14 days)
    pruned = []
    for u in list(disc["urls"].keys()):
        meta = disc["urls"][u]
        age_days = (NOW - float(meta.get("added_at", NOW))) / 86400.0
        if meta.get("fails", 0) >= 3 or (age_days > 14 and float(meta.get("score", 50.0)) < 18.0):
            disc["urls"].pop(u, None)
            pruned.append(u)

    # Cap total URLs to top 180 highest-reputation sources
    if len(disc["urls"]) > 260:
        kept = sorted(
            disc["urls"].items(),
            key=lambda kv: (kv[1].get("fails", 0), -float(kv[1].get("score", 50.0)), -kv[1].get("added_at", 0)),
        )[:260]
        disc["urls"] = dict(kept)
    if len(disc["channels"]) > 60:
        kept_c = sorted(
            disc["channels"].items(),
            key=lambda kv: (kv[1].get("fails", 0), -float(kv[1].get("score", 50.0)), -kv[1].get("added_at", 0)),
        )[:60]
        disc["channels"] = dict(kept_c)

    disc["last_ai_scout"] = int(NOW)
    with open(DISCOVERY_FILE, "w", encoding="utf-8") as f:
        json.dump(disc, f, ensure_ascii=False, indent=2)

    report = {
        "run_at_utc": TODAY_ISO,
        "timestamp": int(NOW),
        "plan_model": plan_model,
        "judge_model": judge_model,
        "queries_used": {"web": web_queries, "github": gh_queries, "gitlab": gl_queries},
        "candidates_found": len(candidate_pool),
        "candidates_probed": len(dossiers),
        "approved_count": len(approved_list),
        "rejected_count": len(rejected_list),
        "pruned_count": len(pruned),
        "total_bank_sources": len(disc["urls"]),
        "approved": approved_list,
        "rejected": rejected_list[:12],
        "pruned": pruned[:12],
    }
    with open(REPORT_FILE, "w", encoding="utf-8") as f:
        json.dump(report, f, ensure_ascii=False, indent=2)

    print(f"=== [AI Scout Done] Approved: {len(approved_list)} | Rejected: {len(rejected_list)} | Pruned: {len(pruned)} | Total Sources: {len(disc['urls'])} ===")


if __name__ == "__main__":
    main()
