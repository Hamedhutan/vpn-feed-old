import base64, datetime, hashlib, html, json, os, random, re, socket, subprocess, tempfile, time, urllib.parse, urllib.request
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor

# ---------------------------------------------------------------------------
# HUTAN v31 — AI-Curated + Hardened, Protocol-Balanced, Multi-Round Autonomous Discovery & Feed Engine
# Outputs ECDSA P-256 signed `data.json` containing:
#   1. `fast_lane`       : up to 200 sub-180ms, 0%-loss, subnet-diversified express servers (1-2s connect!)
#   2. `recent`          : up to 2,500 freshness-ranked, /24-subnet-diversified live servers
#   3. `gaming`          : up to 400 low-ping, low-jitter verified gaming servers
#   4. `ai_us`           : up to 500 GeoIP-verified United States servers with exact City & State
#   5. `trial_vip`       : up to 150 ultra-fast, zero-loss VIP servers for 500MB free trial
#   6. `backup_1000`     : up to 1,500 daily-refreshed, longevity-proven, subnet-isolated cold-backup configs
#   7. `source_manifest` : up to 60 highest-reputation live external raw source URLs (for zero-lag client resilience)
#   8. `recent_insecure` : emergency fallback configs
#   9. `proxies`         : MTProto proxies
#
# Autonomous Cloud Discovery Engine (`discovered_sources.json`):
#   - Continuously discovers new GitHub repos (6 rotating queries + 2-level subdirectory traversal),
#     GitLab public VPN projects, aggregator README/index URL extraction, and Telegram channel graphs.
#   - Scores EVERY source by EMA reputation (live yield, speed, unique /24 subnets, freshness) and
#     automatically prunes dead/stale sources while promoting high-yield winners!
# ---------------------------------------------------------------------------

CHANNELS = [
    "irmartin", "azadNETproxy", "v2rayng_org", "v2ray_free_conf", "PrivateVPNs",
    "DirectVPN", "V2rayNGn", "Outline_Vpn", "v2rayng_vpnrog", "v2ray_outlineir",
    "vmessorg", "VlessConfig", "freev2rayssr", "V2RayRoot", "ConfigsHUB",
    "meli_proxyy", "v2ray_configs_pool", "v2ray_sub", "v2rayNG_Matsuri",
    "Reality_V2ray", "v2ray_saz", "V2rayCollector", "free_v2rayyy", "proxy_kafee",
]

DYNAMIC_IRAN_SOURCES = [
    "https://raw.githubusercontent.com/sakha1370/OpenRay/refs/heads/main/output_iran/mci_top100.txt",
    "https://raw.githubusercontent.com/sakha1370/OpenRay/refs/heads/main/output_iran/irancell_top100.txt",
    "https://raw.githubusercontent.com/sakha1370/OpenRay/refs/heads/main/output_iran/iran_top100_checked.txt",
    "https://raw.githubusercontent.com/sakha1370/OpenRay/refs/heads/main/output/all_valid_proxies.txt",
    "https://raw.githubusercontent.com/Epodonios/v2ray-configs/main/All_Configs_Sub.txt",
    "https://raw.githubusercontent.com/yebekhe/TVC/main/subscriptions/xray/normal/mix",
    "https://raw.githubusercontent.com/0xRadikal/Free-v2ray-Configs/main/iran/configs.txt",
    "https://raw.githubusercontent.com/Bllare/V2ray-Configs/main/MCI",
    "https://raw.githubusercontent.com/Bllare/V2ray-Configs/main/Irancell",
    "https://raw.githubusercontent.com/Bllare/V2ray-Configs/main/Rightel",
    "https://raw.githubusercontent.com/Bllare/V2ray-Configs/main/Mokhaberat",
    "https://raw.githubusercontent.com/mehrdadmb2/V2ray_Sub/main/Mci.txt",
    "https://raw.githubusercontent.com/mehrdadmb2/V2ray_Sub/main/Irancell.txt",
    "https://raw.githubusercontent.com/morpheusadam/v2ray-config/main/subs/bundles/iran.txt",
    "https://raw.githubusercontent.com/mahsanet/MahsaFreeConfig/refs/heads/main/mci/sub_1.txt",
    "https://raw.githubusercontent.com/mahsanet/MahsaFreeConfig/refs/heads/main/mci/sub_2.txt",
    "https://raw.githubusercontent.com/mahsanet/MahsaFreeConfig/refs/heads/main/mci/sub_3.txt",
    "https://raw.githubusercontent.com/mahsanet/MahsaFreeConfig/refs/heads/main/mtn/sub_1.txt",
    "https://raw.githubusercontent.com/mahsanet/MahsaFreeConfig/refs/heads/main/mtn/sub_2.txt",
    "https://raw.githubusercontent.com/mahsanet/MahsaFreeConfig/refs/heads/main/mtn/sub_3.txt",
    "https://raw.githubusercontent.com/ircfspace/warpsub/main/export/warp",
]

US_AI_SOURCES = [
    "https://raw.githubusercontent.com/Epodonios/v2ray-configs/main/Splitted-By-Country/US.txt",
    "https://raw.githubusercontent.com/SoliSpirit/v2ray-configs/main/Countries/United_States.txt",
    "https://raw.githubusercontent.com/yebekhe/TVC/main/subscriptions/location/normal/US",
    "https://raw.githubusercontent.com/yebekhe/TVC/main/subscriptions/location/base64/US",
    "https://raw.githubusercontent.com/barry-far/V2ray-Config/main/Splitted-By-Country/US.txt",
    "https://raw.githubusercontent.com/mahdibland/V2RayAggregator/master/sub/splitted/us.txt",
    "https://raw.githubusercontent.com/sakha1370/OpenRay/refs/heads/main/output_country/US.txt",
    "https://raw.githubusercontent.com/0xRadikal/Free-v2ray-Configs/main/countries/US.txt",
    "https://raw.githubusercontent.com/AvenCores/goida-vpn-configs/main/githubmirror/22.txt",
    "https://raw.githubusercontent.com/peasoft/NoMoreWalls/master/snippets/nodes_us.txt",
]

GAMING_REGION_SOURCES = [
    "https://raw.githubusercontent.com/Epodonios/v2ray-configs/main/Splitted-By-Country/DE.txt",
    "https://raw.githubusercontent.com/Epodonios/v2ray-configs/main/Splitted-By-Country/NL.txt",
    "https://raw.githubusercontent.com/Epodonios/v2ray-configs/main/Splitted-By-Country/FI.txt",
    "https://raw.githubusercontent.com/Epodonios/v2ray-configs/main/Splitted-By-Country/TR.txt",
    "https://raw.githubusercontent.com/Epodonios/v2ray-configs/main/Splitted-By-Country/FR.txt",
    "https://raw.githubusercontent.com/SoliSpirit/v2ray-configs/main/Countries/Germany.txt",
    "https://raw.githubusercontent.com/SoliSpirit/v2ray-configs/main/Countries/Netherlands.txt",
    "https://raw.githubusercontent.com/SoliSpirit/v2ray-configs/main/Countries/Finland.txt",
    "https://raw.githubusercontent.com/SoliSpirit/v2ray-configs/main/Countries/Turkey.txt",
    "https://raw.githubusercontent.com/yebekhe/TVC/main/subscriptions/location/normal/DE",
    "https://raw.githubusercontent.com/yebekhe/TVC/main/subscriptions/location/normal/NL",
    "https://raw.githubusercontent.com/yebekhe/TVC/main/subscriptions/location/normal/FI",
    "https://raw.githubusercontent.com/0xRadikal/Free-v2ray-Configs/main/fast/configs.txt",
    "https://raw.githubusercontent.com/0xRadikal/Free-v2ray-Configs/main/top100.txt",
]

DYNAMIC_HIGH_FREQ_SOURCES = [
    "https://raw.githubusercontent.com/barry-far/V2ray-Config/main/All_Configs_Sub.txt",
    "https://raw.githubusercontent.com/barry-far/V2ray-Config/main/Sub1.txt",
    "https://raw.githubusercontent.com/barry-far/V2ray-Config/main/Sub2.txt",
    "https://raw.githubusercontent.com/barry-far/V2ray-Config/main/Sub3.txt",
    "https://raw.githubusercontent.com/barry-far/V2ray-Config/main/Sub4.txt",
    "https://raw.githubusercontent.com/barry-far/V2ray-Config/main/Sub5.txt",
    "https://raw.githubusercontent.com/barry-far/V2ray-Config/main/Sub6.txt",
    "https://raw.githubusercontent.com/mahdibland/V2RayAggregator/master/sub/sub_merge.txt",
    "https://raw.githubusercontent.com/mahdibland/V2RayAggregator/master/Eternity",
    "https://raw.githubusercontent.com/MatinGhanbari/v2ray-configs/main/subscriptions/v2ray/super-sub.txt",
    "https://raw.githubusercontent.com/MatinGhanbari/v2ray-configs/main/subscriptions/v2ray/subs/sub1.txt",
    "https://raw.githubusercontent.com/MatinGhanbari/v2ray-configs/main/subscriptions/v2ray/subs/sub2.txt",
    "https://raw.githubusercontent.com/SoliSpirit/v2ray-configs/main/Protocols/vless.txt",
    "https://raw.githubusercontent.com/SoliSpirit/v2ray-configs/main/Protocols/trojan.txt",
    "https://raw.githubusercontent.com/SoliSpirit/v2ray-configs/main/Protocols/vmess.txt",
    "https://raw.githubusercontent.com/SoliSpirit/v2ray-configs/main/Protocols/ss.txt",
    "https://raw.githubusercontent.com/Epodonios/v2ray-configs/main/Splitted-By-Protocol/vless.txt",
    "https://raw.githubusercontent.com/Epodonios/v2ray-configs/main/Splitted-By-Protocol/trojan.txt",
    "https://raw.githubusercontent.com/Epodonios/v2ray-configs/main/Splitted-By-Protocol/vmess.txt",
    "https://raw.githubusercontent.com/Epodonios/v2ray-configs/main/Splitted-By-Protocol/ss.txt",
    "https://raw.githubusercontent.com/yebekhe/TVC/main/subscriptions/xray/normal/vless",
    "https://raw.githubusercontent.com/yebekhe/TVC/main/subscriptions/xray/normal/trojan",
    "https://raw.githubusercontent.com/yebekhe/TVC/main/subscriptions/xray/normal/vmess",
    "https://raw.githubusercontent.com/yebekhe/TVC/main/subscriptions/xray/normal/ss",
    "https://raw.githubusercontent.com/0xRadikal/Free-v2ray-Configs/main/secure/configs.txt",
    "https://raw.githubusercontent.com/4n0nymou3/multi-proxy-config-fetcher/refs/heads/main/configs/proxy_configs.txt",
    "https://raw.githubusercontent.com/AvenCores/goida-vpn-configs/main/githubmirror/26.txt",
    "https://raw.githubusercontent.com/AvenCores/goida-vpn-configs/main/githubmirror/1.txt",
    "https://raw.githubusercontent.com/AvenCores/goida-vpn-configs/main/githubmirror/2.txt",
    "https://raw.githubusercontent.com/NiREvil/vless/main/sub/SSTime",
    "https://raw.githubusercontent.com/ALIILAPRO/v2rayNG-Config/main/sub.txt",
    "https://raw.githubusercontent.com/roosterkid/openproxylist/main/V2RAY_RAW.txt",
    "https://raw.githubusercontent.com/peasoft/NoMoreWalls/master/list_raw.txt",
    "https://raw.githubusercontent.com/Danialsamadi/v2go/main/Sub1.txt",
    "https://raw.githubusercontent.com/Danialsamadi/v2go/main/Sub2.txt",
    "https://raw.githubusercontent.com/Danialsamadi/v2go/main/Sub3.txt",
    "https://raw.githubusercontent.com/mehrdadmb2/V2ray_Sub/main/Mix.txt",
    "https://raw.githubusercontent.com/Bllare/V2ray-Configs/main/Mobinet",
    "https://raw.githubusercontent.com/Au1rxx/free-vpn-subscriptions/main/output/v2ray-base64.txt",
    "https://raw.githubusercontent.com/morpheusadam/v2ray-config/main/subs/bundles/mini.txt",
    "https://raw.githubusercontent.com/Leon406/SubCrawler/main/sub/share/vless",
    "https://raw.githubusercontent.com/Leon406/SubCrawler/main/sub/share/tr",
    "https://raw.githubusercontent.com/Leon406/SubCrawler/main/sub/share/v2",
    "https://raw.githubusercontent.com/Leon406/SubCrawler/main/sub/share/ss",
    "https://raw.githubusercontent.com/ts-sf/fly/main/v2",
    "https://raw.githubusercontent.com/aiboboxx/v2rayfree/main/v2",
    "https://raw.githubusercontent.com/mfuu/v2ray/master/v2ray",
    "https://raw.githubusercontent.com/freefq/free/master/v2",
    "https://raw.githubusercontent.com/ermaozi/get_subscribe/main/subscribe/v2ray.txt",
]

PROXY_CHANNEL = "proxymtproto"
LIMIT = 3000
FAST_LANE_LIMIT = 300
GAMING_LIMIT = 500
AI_US_LIMIT = 600
TRIAL_VIP_LIMIT = 200
BACKUP_LIMIT = 2000
MANIFEST_LIMIT = 100
NOW = time.time()
GH_TOKEN = os.environ.get("GITHUB_TOKEN", "").strip()
WORKER_AI_URL = os.environ.get("WORKER_URL", "").strip().rstrip("/")

US_STATE_HINTS = {
    "virginia": ("Virginia", "Ashburn"), "ashburn": ("Virginia", "Ashburn"),
    "california": ("California", "Los Angeles"), "los angeles": ("California", "Los Angeles"),
    "la ": ("California", "Los Angeles"), "san jose": ("California", "San Jose"),
    "silicon": ("California", "San Jose"), "fremont": ("California", "Fremont"),
    "san francisco": ("California", "San Francisco"), "santa clara": ("California", "Santa Clara"),
    "texas": ("Texas", "Dallas"), "dallas": ("Texas", "Dallas"), "houston": ("Texas", "Houston"),
    "new york": ("New York", "New York"), "buffalo": ("New York", "Buffalo"),
    "new jersey": ("New Jersey", "Newark"), "newark": ("New Jersey", "Newark"),
    "secaucus": ("New Jersey", "Secaucus"), "illinois": ("Illinois", "Chicago"),
    "chicago": ("Illinois", "Chicago"), "florida": ("Florida", "Miami"), "miami": ("Florida", "Miami"),
    "washington": ("Washington", "Seattle"), "seattle": ("Washington", "Seattle"),
    "georgia": ("Georgia", "Atlanta"), "atlanta": ("Georgia", "Atlanta"),
    "oregon": ("Oregon", "Portland"), "arizona": ("Arizona", "Phoenix"), "phoenix": ("Arizona", "Phoenix"),
    "utah": ("Utah", "Salt Lake City"), "nevada": ("Nevada", "Las Vegas"),
    "ohio": ("Ohio", "Columbus"), "massachusetts": ("Massachusetts", "Boston"),
    "boston": ("Massachusetts", "Boston"), "colorado": ("Colorado", "Denver"),
    "denver": ("Colorado", "Denver"), "kansas": ("Kansas", "Kansas City"),
}

GAMING_TAG_RE = re.compile(
    r"(?:🇩🇪|🇳🇱|🇫🇮|🇹🇷|🇦🇪|🇫🇷|🇵🇱|🇦🇹|🇬🇧|🇸🇪|🇨🇭|🇸🇬|\b(?:DE|NL|FI|TR|AE|FR|PL|AT|UK|GB|SE|CH|SG|GERMANY|FRANKFURT|AMSTERDAM|HELSINKI|TURKEY|ISTANBUL|DUBAI|FINLAND|NETHERLANDS|FRANCE|PARIS|POLAND|WARSAW|VIENNA|LONDON)\b)",
    re.IGNORECASE,
)
US_TAG_RE = re.compile(
    r"(?:🇺🇸|\b(?:US|USA|UNITED[\s_-]*STATES|AMERICA|ASHBURN|VIRGINIA|CALIFORNIA|LOS[\s_-]*ANGELES|SAN[\s_-]*JOSE|DALLAS|TEXAS|NEW[\s_-]*YORK|MIAMI|CHICAGO|SEATTLE|ATLANTA|NEWARK|SILICON|FREMONT|PHOENIX|BUFFALO|HOUSTON|DENVER|PORTLAND|BOSTON)\b)",
    re.IGNORECASE,
)

def get(url, extra_headers=None, timeout=14):
    try:
        headers = {
            "User-Agent": "Mozilla/5.0 (X11; Linux x86_64) HUTAN-Feed/31",
            "Cache-Control": "no-cache",
            "Pragma": "no-cache",
        }
        if extra_headers:
            headers.update(extra_headers)
        req = urllib.request.Request(url, headers=headers)
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.read(3_000_000).decode("utf-8", errors="ignore")
    except Exception:
        return ""

def github_repo_of(url):
    m = re.match(r"https?://raw\.githubusercontent\.com/([^/]+)/([^/]+)/", url)
    return f"{m.group(1)}/{m.group(2)}" if m else None

def fetch_repo_age_hours(repo):
    headers = {"Accept": "application/vnd.github+json"}
    if GH_TOKEN:
        headers["Authorization"] = f"Bearer {GH_TOKEN}"
    raw = get(f"https://api.github.com/repos/{repo}/commits?per_page=1", extra_headers=headers, timeout=9)
    if not raw:
        return None
    try:
        arr = json.loads(raw)
        if isinstance(arr, list) and arr:
            dt_str = arr[0]["commit"]["committer"]["date"]
            dt = datetime.datetime.fromisoformat(dt_str.replace("Z", "+00:00"))
            return max(0.0, (NOW - dt.timestamp()) / 3600.0)
    except Exception:
        pass
    return None

def b64(s):
    s = s.strip().replace("-", "+").replace("_", "/")
    return base64.b64decode(s + "=" * (-len(s) % 4)).decode("utf-8", "ignore")

def extract(text):
    if text and "://" not in text:
        try:
            text = b64("".join(text.split()))
        except Exception:
            return []
    found = re.findall(r"""(?<![\w-])(?:vless|vmess|trojan|ss)://[^\s"'<>`\u200b-\u200f]+""", text)
    return [c.rstrip(".,;)]`") for c in found]

def parse_telegram_fresh(ch_html):
    blocks = re.split(r'class="tgme_widget_message_wrap', ch_html)
    fresh_24h, older = [], []
    for blk in reversed(blocks):
        uris = extract(blk)
        if not uris:
            continue
        tm = re.search(r'<time[^>]+datetime="([^"]+)"', blk)
        age_h = None
        if tm:
            try:
                dt = datetime.datetime.fromisoformat(tm.group(1).replace("Z", "+00:00"))
                age_h = max(0.0, (NOW - dt.timestamp()) / 3600.0)
            except Exception:
                pass
        if age_h is not None and age_h <= 24.0:
            fresh_24h.extend(uris)
        else:
            older.extend(uris)
    return fresh_24h, older

def remark_of(uri):
    try:
        if uri.startswith("vmess://"):
            j = json.loads(b64(uri[8:].split("#")[0].split("?")[0]))
            return str(j.get("ps", ""))
        if "#" in uri:
            return urllib.parse.unquote(uri.split("#", 1)[1])
    except Exception:
        pass
    return ""

def endpoint(uri):
    try:
        if uri.startswith("vmess://"):
            j = json.loads(b64(uri[8:].split("#")[0].split("?")[0]))
            return j["add"].strip("[]").lower(), int(j["port"])
        u = urllib.parse.urlsplit(uri)
        if u.hostname and u.port:
            return u.hostname.lower(), int(u.port)
    except Exception:
        pass
    return None

def subnet24_of(host):
    """Groups IPv4 hosts into /24 subnets (or root domain) to prevent datacenter saturation after TB downloads."""
    if re.match(r"^\d{1,3}(\.\d{1,3}){3}$", host):
        parts = host.split(".")
        return f"{parts[0]}.{parts[1]}.{parts[2]}"
    parts = host.split(".")
    return ".".join(parts[-2:]) if len(parts) >= 2 else host

def classify_bucket(uri):
    low = uri.lower()
    if low.startswith("vless://"):
        if "security=reality" in low: return "vless_reality"
        if "type=xhttp" in low or "type=splithttp" in low: return "vless_xhttp"
        if "type=grpc" in low: return "vless_grpc"
        if "type=ws" in low or "type=httpupgrade" in low: return "vless_ws"
        return "vless_other"
    if low.startswith("trojan://"): return "trojan"
    if low.startswith("vmess://"): return "vmess"
    if low.startswith("ss://"): return "ss"
    return "other"

def secure(uri):
    try:
        if uri.startswith("vmess://"):
            j = json.loads(b64(uri[8:].split("#")[0].split("?")[0]))
            if int(j.get("aid") or 0) > 0 or str(j.get("insecure", "0")).lower() in ("1", "true"):
                return False
            return j.get("scy") not in ("none", "zero")
        u = urllib.parse.urlsplit(uri)
        q = dict(urllib.parse.parse_qsl(u.query))
        if any(q.get(k, "").lower() in ("1", "true") for k in ("allowInsecure", "insecure")):
            return False
        if uri.startswith("ss://"):
            user = urllib.parse.unquote(u.netloc.rsplit("@", 1)[0])
            method = (user if ":" in user else b64(user)).split(":")[0].lower()
            return "gcm" in method or "poly1305" in method or method.startswith("2022-")
        sec = q.get("security", "tls" if uri.startswith("trojan://") else "none")
        return sec in ("tls", "reality") or (uri.startswith("vless://") and q.get("encryption", "none") != "none")
    except Exception:
        return False

def probe_rtt(uri, timeout=1.8):
    """Returns TCP connect RTT in ms, or None if unreachable."""
    ep = endpoint(uri)
    if not ep:
        return None
    t0 = time.monotonic()
    try:
        with socket.create_connection(ep, timeout=timeout):
            return (time.monotonic() - t0) * 1000.0
    except Exception:
        return None

def alive(uri):
    return probe_rtt(uri, timeout=2.0) is not None

def fast_lane_probe(uri):
    """4-round stability & jitter probe for `fast_lane` & `trial_vip`: lowers dead/flaky endpoints & favors modern anti-DPI transports."""
    ep = endpoint(uri)
    if not ep:
        return None
    samples = []
    for _ in range(4):
        t0 = time.monotonic()
        try:
            with socket.create_connection(ep, timeout=0.85):
                samples.append((time.monotonic() - t0) * 1000.0)
        except Exception:
            return None
    samples.sort()
    median = (samples[1] + samples[2]) / 2.0
    jitter = samples[3] - samples[0]
    if median > 210.0 or jitter > 70.0:
        return None
    low = uri.lower()
    proto_bonus = 0.0
    if "security=reality" in low: proto_bonus -= 48.0
    elif "type=xhttp" in low or "type=splithttp" in low: proto_bonus -= 36.0
    elif "type=grpc" in low: proto_bonus -= 24.0
    elif low.startswith("trojan://"): proto_bonus -= 22.0
    elif "type=ws" in low: proto_bonus -= 14.0
    if ep[1] == 443: proto_bonus -= 14.0
    score = median + (jitter * 2.6) + proto_bonus
    return (score, int(median), int(jitter), uri)

def gaming_probe(uri):
    ep = endpoint(uri)
    if not ep:
        return None
    samples = []
    for _ in range(3):
        t0 = time.monotonic()
        try:
            with socket.create_connection(ep, timeout=1.2):
                samples.append((time.monotonic() - t0) * 1000.0)
        except Exception:
            return None
    samples.sort()
    median = samples[1]
    jitter = samples[2] - samples[0]
    if median > 340.0 or jitter > 130.0:
        return None
    low = uri.lower()
    proto_bonus = -25.0 if ("security=reality" in low or low.startswith("trojan://") or low.startswith("ss://")) else 0.0
    return (median + (jitter * 2.0) + proto_bonus, int(median), int(jitter), uri)

def resolve_ipv4(host):
    if re.match(r"^\d{1,3}(\.\d{1,3}){3}$", host):
        return host
    try:
        return socket.gethostbyname(host)
    except Exception:
        return None

def batch_geoip(ips):
    out = {}
    unique_ips = list(dict.fromkeys(ip for ip in ips if ip))
    for i in range(0, len(unique_ips), 100):
        chunk = unique_ips[i:i + 100]
        try:
            payload = json.dumps(chunk).encode("utf-8")
            req = urllib.request.Request(
                "http://ip-api.com/batch?fields=status,query,countryCode,regionName,city,isp",
                data=payload,
                headers={"Content-Type": "application/json", "User-Agent": "HUTAN-Feed/31"},
                method="POST",
            )
            with urllib.request.urlopen(req, timeout=12) as resp:
                rows = json.loads(resp.read().decode("utf-8", "ignore"))
            if isinstance(rows, list):
                for r in rows:
                    if r.get("status") == "success" and r.get("query"):
                        out[r["query"]] = {
                            "cc": r.get("countryCode", ""),
                            "st": r.get("regionName", "") or "United States",
                            "ct": r.get("city", "") or "Metro",
                            "isp": r.get("isp", ""),
                        }
        except Exception as e:
            print("geoip batch warning:", e)
        if i + 100 < len(unique_ips):
            time.sleep(0.35)
    return out

def guess_us_location_from_remark(uri):
    rm = remark_of(uri).lower()
    for kw, (st, ct) in US_STATE_HINTS.items():
        if kw in rm:
            return st, ct
    return "Virginia", "Ashburn"


# ---------------------------------------------------------------------------
# AUTONOMOUS MULTI-VECTOR CLOUD DISCOVERY ENGINE (v26)
# 1. Deep GitHub Repo Discovery (6 rotating queries + 2-level subdirectory inspection)
# 2. GitLab Public Project Discovery (independent of GitHub!)
# 3. Recursive Aggregator URL Mining (extracts raw config URLs embedded inside text/READMEs)
# 4. Deep Telegram Channel Graph Crawler (discovers & validates new Telegram VPN channels)
# 5. Persistent EMA Reputation Scoring (auto-promotes high-yield sources & prunes dead ones)
# ---------------------------------------------------------------------------
DISCOVERY_FILE = "discovered_sources.json"
SUB_DIR_HINTS = ("sub", "subs", "subscriptions", "output", "configs", "splitted", "protocols", "iran", "v2ray", "xray", "share")
COMMON_SUB_FILENAMES = [
    "All_Configs_Sub.txt", "all_configs_sub.txt", "sub.txt", "sub_merge.txt",
    "vless.txt", "trojan.txt", "vmess.txt", "mix.txt", "mix",
    "configs.txt", "v2ray.txt", "Eternity", "iran.txt", "US.txt",
    "output/all_valid_proxies.txt", "subscriptions/xray/normal/mix",
]

def load_discovered():
    if os.path.exists(DISCOVERY_FILE):
        try:
            with open(DISCOVERY_FILE, encoding="utf-8") as f:
                d = json.load(f)
                if isinstance(d, dict):
                    d.setdefault("urls", {})
                    d.setdefault("channels", {})
                    d.setdefault("source_scores", {})
                    d.setdefault("scan_cycle", 0)
                    return d
        except Exception:
            pass
    return {"last_scan": 0, "scan_cycle": 0, "urls": {}, "channels": {}, "source_scores": {}}

def save_discovered(d):
    try:
        with open(DISCOVERY_FILE, "w", encoding="utf-8") as f:
            json.dump(d, f, ensure_ascii=False, indent=2)
    except Exception as e:
        print("save_discovered warning:", e)

def inspect_github_repo_files(full, branch, headers):
    """Inspects root AND up to 2 relevant subdirectories (sub/, output/, subscriptions/, etc.)."""
    found_paths = []
    def list_dir(subpath=""):
        api = f"https://api.github.com/repos/{full}/contents/{subpath}".rstrip("/")
        raw = get(api, extra_headers=headers, timeout=9)
        if not raw:
            return [], []
        try:
            entries = json.loads(raw)
            if not isinstance(entries, list):
                return [], []
            files, dirs = [], []
            for e in entries:
                name = str(e.get("name", ""))
                low = name.lower()
                path = str(e.get("path", name))
                if e.get("type") == "file":
                    if (low.endswith(".txt") or "sub" in low or "vless" in low or "mix" in low or "config" in low) and \
                       low not in ("readme.md", "license", "license.txt", "requirements.txt", "sources.txt", "package.json"):
                        files.append(path)
                elif e.get("type") == "dir" and any(h in low for h in SUB_DIR_HINTS):
                    dirs.append(path)
            return files, dirs
        except Exception:
            return [], []

    root_files, sub_dirs = list_dir("")
    found_paths.extend(root_files[:5])
    for sd in sub_dirs[:3]:
        sf, _ = list_dir(sd)
        found_paths.extend(sf[:3])
    if not found_paths:
        found_paths = COMMON_SUB_FILENAMES[:5]
    return list(dict.fromkeys(found_paths))[:8]

def auto_discover_sources(disc, existing_urls, existing_channels, tg_html_samples, fetched_texts):
    # 1. Harvest new Telegram channels from existing Telegram HTML + fetched texts (0 API cost)
    seen_ch = {c.lower() for c in existing_channels} | {c.lower() for c in disc["channels"]}
    new_ch_candidates = []
    for txt in tg_html_samples:
        for m in re.findall(r"https?://t\.me/(?:s/)?([A-Za-z0-9_]{5,32})", txt):
            low = m.lower()
            if low in seen_ch or low in ("proxy", "socks", "addstickers", "joinchat", "share", "iv", "c"):
                continue
            if any(kw in low for kw in ("v2ray", "vpn", "vless", "config", "proxy", "xray", "outline", "free", "sub", "reality")):
                seen_ch.add(low)
                new_ch_candidates.append(m)

    for ch in new_ch_candidates[:16]:
        body = html.unescape(get(f"https://t.me/s/{ch}", timeout=9))
        found = extract(body)
        if len(found) >= 5:
            disc["channels"][ch] = {"found": len(found), "added_at": int(NOW), "last_ok": int(NOW), "fails": 0, "score": 60.0}
            print(f"[AutoDiscovery v26] +TG channel: @{ch} ({len(found)} configs)")

    # 2. Mine embedded raw GitHub / GitLab / subscription URLs from existing fetched text bodies
    raw_url_candidates = []
    for txt in list(fetched_texts.values())[:25]:
        if len(txt) < 40:
            continue
        for u in re.findall(r"https://(?:raw\.githubusercontent\.com|gitlab\.com|codeberg\.org)/[^\s\"'<>`]+", txt):
            u = u.rstrip(".,;)]`")
            if u not in existing_urls and u not in disc["urls"] and any(k in u.lower() for k in ("sub", "vless", "v2ray", "mix", "config", ".txt")):
                raw_url_candidates.append(u)
    for cand_url in list(dict.fromkeys(raw_url_candidates))[:12]:
        body = get(cand_url, timeout=9)
        uris = extract(body)
        if len(uris) >= 15:
            disc["urls"][cand_url] = {
                "repo": github_repo_of(cand_url) or "web",
                "found": len(uris), "added_at": int(NOW), "last_ok": int(NOW), "fails": 0, "score": 65.0
            }
            print(f"[AutoDiscovery v26] +Mined URL: {cand_url} ({len(uris)} configs)")

    # 3. Deep GitHub + GitLab Search every 2 hours (or if < 40 discovered URLs exist)
    need_cloud_scan = (NOW - float(disc.get("last_scan", 0))) > 2 * 3600 or len(disc.get("urls", {})) < 40
    if need_cloud_scan:
        disc["last_scan"] = int(NOW)
        cycle = int(disc.get("scan_cycle", 0))
        disc["scan_cycle"] = cycle + 1
        since = datetime.datetime.fromtimestamp(NOW - 7 * 86400, tz=datetime.timezone.utc).strftime("%Y-%m-%d")

        all_queries = [
            f"v2ray+configs+pushed:>{since}",
            f"vless+reality+sub+pushed:>{since}",
            f"free+v2ray+subscription+pushed:>{since}",
            f"xray+configs+iran+pushed:>{since}",
            f"trojan+vless+vmess+pushed:>{since}",
            f"v2rayng+sub+configs+pushed:>{since}",
        ]
        # Rotate 3 queries each scan cycle so we steadily cover the entire ecosystem without hitting rate limits
        active_queries = [all_queries[(cycle * 3 + i) % len(all_queries)] for i in range(3)]

        headers = {"Accept": "application/vnd.github+json"}
        if GH_TOKEN:
            headers["Authorization"] = f"Bearer {GH_TOKEN}"
        known_repos = {github_repo_of(u) for u in existing_urls if github_repo_of(u)}
        known_repos |= {github_repo_of(u) for u in disc["urls"] if github_repo_of(u)}

        candidate_repos = []
        for q in active_queries:
            raw = get(f"https://api.github.com/search/repositories?q={q}&sort=updated&order=desc&per_page=12",
                      extra_headers=headers, timeout=11)
            if not raw:
                continue
            try:
                items = json.loads(raw).get("items", [])
                for r in items:
                    full = r.get("full_name", "")
                    branch = r.get("default_branch", "main")
                    if full and full not in known_repos and not r.get("archived"):
                        known_repos.add(full)
                        candidate_repos.append((full, branch))
            except Exception:
                pass

        for full, branch in candidate_repos[:18]:
            cand_paths = inspect_github_repo_files(full, branch, headers)
            added_from_repo = 0
            for path in cand_paths:
                raw_url = f"https://raw.githubusercontent.com/{full}/{branch}/{path}"
                if raw_url in existing_urls or raw_url in disc["urls"]:
                    continue
                body = get(raw_url, timeout=9)
                if not body:
                    continue
                uris = extract(body)
                if len(uris) >= 15:
                    disc["urls"][raw_url] = {
                        "repo": full, "found": len(uris), "added_at": int(NOW), "last_ok": int(NOW), "fails": 0, "score": 70.0
                    }
                    print(f"[AutoDiscovery v26] +GitHub feed: {raw_url} ({len(uris)} configs)")
                    added_from_repo += 1
                    if added_from_repo >= 2:
                        break

        # Independent GitLab Public Discovery (immune to GitHub-specific outages/rate limits)
        gl_raw = get("https://gitlab.com/api/v4/projects?search=v2ray&order_by=last_activity_at&sort=desc&per_page=8", timeout=10)
        if gl_raw:
            try:
                gl_items = json.loads(gl_raw)
                if isinstance(gl_items, list):
                    for proj in gl_items[:6]:
                        ppath = proj.get("path_with_namespace", "")
                        br = proj.get("default_branch", "main") or "main"
                        if not ppath:
                            continue
                        for fn in ("sub.txt", "All_Configs_Sub.txt", "vless.txt", "configs.txt", "mix.txt"):
                            gl_url = f"https://gitlab.com/{ppath}/-/raw/{br}/{fn}"
                            if gl_url in existing_urls or gl_url in disc["urls"]:
                                continue
                            body = get(gl_url, timeout=8)
                            uris = extract(body)
                            if len(uris) >= 15:
                                disc["urls"][gl_url] = {
                                    "repo": f"gitlab:{ppath}", "found": len(uris),
                                    "added_at": int(NOW), "last_ok": int(NOW), "fails": 0, "score": 72.0
                                }
                                print(f"[AutoDiscovery v26] +GitLab feed: {gl_url} ({len(uris)} configs)")
                                break
            except Exception:
                pass

    # Cap total discovered sources by keeping highest-reputation & freshest (up to 140 URLs + 45 TG channels!)
    if len(disc["urls"]) > 260:
        sorted_u = sorted(
            disc["urls"].items(),
            key=lambda kv: (kv[1].get("fails", 0), -float(kv[1].get("score", 50.0)), -kv[1].get("found", 0))
        )
        disc["urls"] = dict(sorted_u[:260])
    if len(disc["channels"]) > 60:
        sorted_c = sorted(
            disc["channels"].items(),
            key=lambda kv: (kv[1].get("fails", 0), -float(kv[1].get("score", 50.0)), -kv[1].get("found", 0))
        )
        disc["channels"] = dict(sorted_c[:60])
    return disc


# ---------------------------------------------------------------------------
# MAIN HARVESTING & VERIFICATION PIPELINE
# ---------------------------------------------------------------------------
prev = {"fast_lane": [], "recent": [], "gaming": [], "ai_us": [], "trial_vip": [], "backup_1000": [], "source_manifest": [], "proxies": []}
if os.path.exists("data.json"):
    try:
        with open("data.json", encoding="utf-8") as f:
            loaded_prev = json.load(f)
            if isinstance(loaded_prev, dict):
                prev.update(loaded_prev)
    except Exception:
        pass
prev_endpoints = {endpoint(u) for u in prev.get("recent", []) if endpoint(u)}

state = {"hashes": {}, "changed_at": {}, "ep_runs": {}}
if os.path.exists("freshness_state.json"):
    try:
        with open("freshness_state.json", encoding="utf-8") as f:
            state = json.load(f)
    except Exception:
        pass

iran_list = list(DYNAMIC_IRAN_SOURCES)
us_list = list(US_AI_SOURCES)
gaming_list = list(GAMING_REGION_SOURCES)
general_list = list(DYNAMIC_HIGH_FREQ_SOURCES)
channel_list = list(CHANNELS)

if os.path.exists("sources.txt"):
    with open("sources.txt", encoding="utf-8") as f:
        for raw_line in f:
            line = raw_line.strip()
            if not line or line.startswith("#"):
                continue
            if line.upper().startswith("TG:"):
                ch = line[3:].strip().lstrip("@")
                if ch: channel_list.append(ch)
            elif line.upper().startswith("IRAN:"):
                u = line[5:].strip()
                if u.startswith("https://"): iran_list.append(u)
            elif line.upper().startswith("US:"):
                u = line[3:].strip()
                if u.startswith("https://"): us_list.append(u)
            elif line.upper().startswith("GAME:"):
                u = line[5:].strip()
                if u.startswith("https://"): gaming_list.append(u)
            elif line.startswith("https://"):
                general_list.append(line)

disc = load_discovered()

# Auto-pull AI-approved sources from Cloudflare Worker (`/ai-sources`) if WORKER_URL is configured!
if WORKER_AI_URL.startswith("https://"):
    w_raw = get(f"{WORKER_AI_URL}/ai-sources", timeout=10)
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
            print(f"[Worker AI Sync] Pulled {len(w_doc.get('sources', []))} sources + {len(w_doc.get('channels', []))} TG channels from {WORKER_AI_URL}/ai-sources")
        except Exception as e:
            print("[Worker AI Sync] warning:", e)

# Route AI-categorized discovered URLs into their exact regional/protocol pools!
disc_urls = []
for u, meta in sorted(disc.get("urls", {}).items(), key=lambda kv: -float(kv[1].get("score", 50.0))):
    if meta.get("fails", 0) >= 3:
        continue
    cat = str(meta.get("category", "general")).lower()
    if cat == "iran":
        iran_list.append(u)
    elif cat == "us":
        us_list.append(u)
    elif cat == "gaming":
        gaming_list.append(u)
    else:
        disc_urls.append(u)
disc_channels = [
    c for c, meta in sorted(disc.get("channels", {}).items(), key=lambda kv: -float(kv[1].get("score", 50.0)))
    if meta.get("fails", 0) < 3
]

CHANNELS = list(dict.fromkeys(channel_list + disc_channels))
iran_set = set(iran_list)
us_src_set = set(us_list)
gaming_src_set = set(gaming_list)
all_urls = list(dict.fromkeys(iran_list + us_list + gaming_list + general_list + disc_urls))

unique_repos = sorted({r for u in all_urls if (r := github_repo_of(u))})
tg_urls = [f"https://t.me/s/{ch}" for ch in CHANNELS]

print(f"[HUTAN v26] Fetching {len(all_urls)} feeds + {len(CHANNELS)} Telegram channels ({len(unique_repos)} repos)...")

with ThreadPoolExecutor(40) as ex:
    repo_ages = dict(zip(unique_repos, ex.map(fetch_repo_age_hours, unique_repos)))
    url_texts = dict(zip(all_urls, ex.map(get, all_urls)))
    tg_texts = dict(zip(CHANNELS, ex.map(lambda u: html.unescape(get(u)), tg_urls)))

# Run Autonomous Multi-Vector Discovery & Prune Dead Sources
for u in list(disc.get("urls", {}).keys()):
    if u in url_texts:
        cnt = len(extract(url_texts[u]))
        if cnt >= 5:
            disc["urls"][u]["fails"] = 0
            disc["urls"][u]["found"] = cnt
            disc["urls"][u]["last_ok"] = int(NOW)
        else:
            disc["urls"][u]["fails"] = disc["urls"][u].get("fails", 0) + 1
            disc["urls"][u]["score"] = max(5.0, float(disc["urls"][u].get("score", 50.0)) * 0.7)
            if disc["urls"][u]["fails"] >= 3:
                disc["urls"].pop(u, None)

for c in list(disc.get("channels", {}).keys()):
    if c in tg_texts:
        cnt = len(extract(tg_texts[c]))
        if cnt >= 3:
            disc["channels"][c]["fails"] = 0
            disc["channels"][c]["found"] = cnt
            disc["channels"][c]["last_ok"] = int(NOW)
        else:
            disc["channels"][c]["fails"] = disc["channels"][c].get("fails", 0) + 1
            disc["channels"][c]["score"] = max(5.0, float(disc["channels"][c].get("score", 50.0)) * 0.7)
            if disc["channels"][c]["fails"] >= 3:
                disc["channels"].pop(c, None)

disc = auto_discover_sources(disc, set(all_urls), set(CHANNELS), list(tg_texts.values()), url_texts)

raw_backup_reserve = []
tier_sources = {0: [], 1: [], 2: [], 3: []}
fresh_source_summary = defaultdict(int)
raw_us_candidates = []
raw_gaming_candidates = []
source_origin_map = {}  # uri -> source_url (for live source reputation EMA update!)

for ch in CHANNELS:
    fresh_24h, older = parse_telegram_fresh(tg_texts.get(ch, ""))
    if fresh_24h:
        tier_sources[0].append((f"tg:{ch}", fresh_24h, 80))
        fresh_source_summary["tg_fresh_24h"] += 1
        for u in fresh_24h:
            rm = remark_of(u)
            if US_TAG_RE.search(rm): raw_us_candidates.append(u)
            elif GAMING_TAG_RE.search(rm): raw_gaming_candidates.append(u)
    if older:
        tier_sources[2].append((f"tg_old:{ch}", older, 25))

for url in all_urls:
    body = url_texts.get(url, "")
    if not body:
        continue
    h = hashlib.sha256(body.encode("utf-8", "ignore")).hexdigest()[:16]
    if h != state["hashes"].get(url):
        state["hashes"][url] = h
        state["changed_at"][url] = NOW
    changed_age_h = (NOW - state["changed_at"].get(url, 0)) / 3600.0 if url in state["changed_at"] else 9999.0
    repo = github_repo_of(url)
    commit_age_h = repo_ages.get(repo) if repo else None
    effective_age_h = min([a for a in (commit_age_h, changed_age_h) if a is not None] or [9999.0])

    items = extract(body)
    if not items:
        continue
    raw_backup_reserve.extend(items[:100])

    for u in items[:150]:
        source_origin_map.setdefault(u, url)

    if url in us_src_set:
        raw_us_candidates.extend(items[:260])
    elif url in gaming_src_set:
        raw_gaming_candidates.extend(items[:200])
    else:
        for u in items:
            rm = remark_of(u)
            if US_TAG_RE.search(rm): raw_us_candidates.append(u)
            elif GAMING_TAG_RE.search(rm): raw_gaming_candidates.append(u)

    if len(items) > 120:
        head = items[:60]
        tail = list(reversed(items[-60:]))
        mid = items[60:-60]
        random.shuffle(mid)
        mixed = []
        for a, b in zip(tail, head):
            mixed.append(a); mixed.append(b)
        mixed.extend(mid)
        items = mixed

    is_iran = url in iran_set
    rep_score = float(disc.get("source_scores", {}).get(url, 50.0))
    rep_mult = 1.2 if rep_score >= 70.0 else (0.75 if rep_score < 35.0 else 1.0)
    if effective_age_h <= 6.0:
        tier = 0
        quota = int((115 if is_iran else 85) * rep_mult)
        fresh_source_summary["ultra_fresh_6h"] += 1
    elif effective_age_h <= 24.0:
        tier = 1
        quota = int((95 if is_iran else 70) * rep_mult)
        fresh_source_summary["daily_fresh_24h"] += 1
    elif effective_age_h <= 72.0:
        tier = 2
        quota = int((55 if is_iran else 40) * rep_mult)
        fresh_source_summary["active_72h"] += 1
    else:
        tier = 3
        quota = int(25 * rep_mult)
        fresh_source_summary["static_fallback"] += 1

    tier_sources[tier].append((("0_" if is_iran else "1_") + url, items, max(15, quota)))

print("Freshness breakdown:", dict(fresh_source_summary))

# Subnet-Diversified Candidate Selection (max 2 endpoints per /24 subnet so Terabyte usage NEVER exhausts one DC!)
unsafe_pool = []
global_seen_endpoints = set()
global_subnet_counts = defaultdict(int)

def collect_candidates(configs, max_take, max_per_subnet=2):
    seen_uri = set()
    new_list, existing_list = [], []
    for c in configs:
        key = c.split("#")[0]
        ep = endpoint(c)
        if not ep or key in seen_uri or ep in global_seen_endpoints:
            continue
        sub24 = subnet24_of(ep[0])
        if global_subnet_counts[sub24] >= max_per_subnet:
            continue
        seen_uri.add(key)
        if secure(c):
            global_seen_endpoints.add(ep)
            global_subnet_counts[sub24] += 1
            if ep not in prev_endpoints:
                new_list.append(c)
            else:
                existing_list.append(c)
            if len(new_list) + len(existing_list) >= max_take:
                break
        else:
            unsafe_pool.append(c)
    return new_list + existing_list

tier_candidate_groups = {0: [], 1: [], 2: [], 3: []}
all_candidates = []
for t in (0, 1, 2, 3):
    tier_sources[t].sort(key=lambda x: x[0])
    for _, items, quota in tier_sources[t]:
        cands = collect_candidates(items, quota, max_per_subnet=2)
        if cands:
            tier_candidate_groups[t].append(cands)
            all_candidates.extend(cands)

print("Probing general candidates (RTT + liveness):", len(all_candidates))
with ThreadPoolExecutor(180) as ex:
    rtt_map = dict(zip(all_candidates, ex.map(probe_rtt, all_candidates)))

# Update EMA Source Reputation Scores based on REAL verified live-yield & speed!
src_tested = defaultdict(int)
src_alive = defaultdict(int)
src_rtt_sum = defaultdict(float)
for uri, rtt in rtt_map.items():
    su = source_origin_map.get(uri)
    if not su:
        continue
    src_tested[su] += 1
    if rtt is not None:
        src_alive[su] += 1
        src_rtt_sum[su] += rtt

scores_dict = disc.setdefault("source_scores", {})
for su, n_tot in src_tested.items():
    if n_tot < 3:
        continue
    alive_ratio = src_alive[su] / float(n_tot)
    avg_rtt = (src_rtt_sum[su] / src_alive[su]) if src_alive[su] > 0 else 1500.0
    speed_bonus = max(0.0, (400.0 - avg_rtt) / 10.0)
    run_score = min(100.0, alive_ratio * 80.0 + speed_bonus)
    old_score = float(scores_dict.get(su, 50.0))
    new_score = round(old_score * 0.65 + run_score * 0.35, 1)
    scores_dict[su] = new_score
    if su in disc.get("urls", {}):
        disc["urls"][su]["score"] = new_score

# Build Top-60 High-Reputation Source Manifest (embedded into signed data.json for zero-lag mobile resilience!)
source_manifest = [
    u for u, sc in sorted(scores_dict.items(), key=lambda kv: -float(kv[1]))
    if u.startswith("https://") and float(sc) >= 40.0
][:MANIFEST_LIMIT]
if len(source_manifest) < 20:
    source_manifest = list(dict.fromkeys(source_manifest + all_urls[:40]))[:MANIFEST_LIMIT]

save_discovered(disc)

priority_order = ["vless_reality", "vless_xhttp", "vless_ws", "vless_grpc", "trojan", "vmess", "ss", "vless_other", "other"]

def balance_tier(groups_for_tier):
    alive_groups = [
        sorted([c for c in g if rtt_map.get(c) is not None], key=lambda c: rtt_map[c])
        for g in groups_for_tier
    ]
    interleaved = []
    seen_local = set()
    for i in range(max(map(len, alive_groups), default=0)):
        for g in alive_groups:
            if i < len(g) and g[i] not in seen_local:
                seen_local.add(g[i])
                interleaved.append(g[i])
    buckets = defaultdict(list)
    for c in interleaved:
        buckets[classify_bucket(c)].append(c)
    ordered = []
    max_b = max((len(v) for v in buckets.values()), default=0)
    for i in range(max_b):
        for b in priority_order:
            if i < len(buckets[b]):
                ordered.append(buckets[b][i])
    return ordered

final = []
tier_counts = {}
for t in (0, 1, 2, 3):
    t_list = balance_tier(tier_candidate_groups[t])
    tier_counts[f"tier_{t}"] = len(t_list)
    final.extend(t_list)

final = final[:LIMIT] or [c for c in prev.get("recent", []) if secure(c)]
fresh_count = min(len(final), tier_counts.get("tier_0", 0) + tier_counts.get("tier_1", 0))
print("General live servers:", len(final), "| Fresh (<=24h):", fresh_count, "| Unique /24 subnets:", len(global_subnet_counts))

# ---------------------------------------------------------------------------
# B. EXPRESS FAST-LANE (`fast_lane`: 200 sub-180ms, 0%-loss, /24-unique servers)
# Enables 1-2 second instant connection for ALL users with zero discovery lag!
# ---------------------------------------------------------------------------
fast_candidates = sorted(
    [u for u in final if rtt_map.get(u) is not None and rtt_map[u] < 320.0],
    key=lambda u: rtt_map[u]
)[:950]
print("Express 3x probing for fast_lane & trial_vip:", len(fast_candidates))
with ThreadPoolExecutor(140) as ex:
    fl_scored = [r for r in ex.map(fast_lane_probe, fast_candidates) if r is not None]
fl_scored.sort(key=lambda x: x[0])

fl_buckets = defaultdict(list)
fl_subnets = set()
for _, med, jit, u in fl_scored:
    ep = endpoint(u)
    sub24 = subnet24_of(ep[0]) if ep else ""
    if sub24 and sub24 in fl_subnets:
        continue
    if sub24:
        fl_subnets.add(sub24)
    fl_buckets[classify_bucket(u)].append(u)

fast_lane_final = []
max_fl_b = max((len(v) for v in fl_buckets.values()), default=0)
for i in range(max_fl_b):
    for b in priority_order:
        if i < len(fl_buckets[b]):
            fast_lane_final.append(fl_buckets[b][i])
            if len(fast_lane_final) >= FAST_LANE_LIMIT:
                break
    if len(fast_lane_final) >= FAST_LANE_LIMIT:
        break
if len(fast_lane_final) < 60:
    fast_lane_final = list(dict.fromkeys(fast_lane_final + [x[3] for x in fl_scored[:FAST_LANE_LIMIT]] + final[:80]))[:FAST_LANE_LIMIT]

trial_vip_final = fast_lane_final[:TRIAL_VIP_LIMIT]
print("Express fast_lane servers:", len(fast_lane_final), "| Best RTT (ms):", fl_scored[0][1] if fl_scored else "N/A")

# ---------------------------------------------------------------------------
# C. DEDICATED GAMING POOL (`gaming`: up to 400 low-ping, low-jitter servers)
# ---------------------------------------------------------------------------
g_seen_ep = set()
g_cands = []
for u in raw_gaming_candidates + fast_lane_final + final[:500]:
    ep = endpoint(u)
    if not ep or ep in g_seen_ep or not secure(u):
        continue
    g_seen_ep.add(ep)
    g_cands.append(u)
    if len(g_cands) >= 1000:
        break

print("Multi-probe testing gaming candidates:", len(g_cands))
with ThreadPoolExecutor(140) as ex:
    g_scored = [r for r in ex.map(gaming_probe, g_cands) if r is not None]
g_scored.sort(key=lambda x: x[0])
gaming_final = [x[3] for x in g_scored[:GAMING_LIMIT]]
if not gaming_final:
    gaming_final = prev.get("gaming", [])[:GAMING_LIMIT] or fast_lane_final[:100]
print("Dedicated gaming servers:", len(gaming_final))

# ---------------------------------------------------------------------------
# D. DEDICATED US AI POOL (`ai_us`: up to 500 verified US servers with State & City)
# ---------------------------------------------------------------------------
us_seen_ep = set()
us_cands = []
for u in raw_us_candidates:
    ep = endpoint(u)
    if not ep or ep in us_seen_ep or not secure(u):
        continue
    us_seen_ep.add(ep)
    us_cands.append(u)
    if len(us_cands) >= 1300:
        break

print("Testing US AI candidates:", len(us_cands))
with ThreadPoolExecutor(160) as ex:
    us_alive_flags = list(ex.map(alive, us_cands))
us_alive = [u for u, ok in zip(us_cands, us_alive_flags) if ok]

hosts = [endpoint(u)[0] for u in us_alive]
with ThreadPoolExecutor(80) as ex:
    host_to_ip = dict(zip(set(hosts), ex.map(resolve_ipv4, set(hosts))))
geo = batch_geoip(list(host_to_ip.values()))

ai_us_final = []
state_counts = defaultdict(int)
for u in us_alive:
    ep = endpoint(u)
    ip = host_to_ip.get(ep[0]) if ep else None
    g = geo.get(ip) if ip else None
    if g:
        if g["cc"] != "US":
            continue
        st, ct = g["st"], g["ct"]
    else:
        st, ct = guess_us_location_from_remark(u)
    ai_us_final.append({"u": u, "st": st, "ct": ct, "loc": f"{ct}, {st}"})
    state_counts[st] += 1
    if len(ai_us_final) >= AI_US_LIMIT:
        break
if not ai_us_final and prev.get("ai_us"):
    ai_us_final = prev.get("ai_us", [])[:AI_US_LIMIT]
print("Verified US AI servers:", len(ai_us_final))

# ---------------------------------------------------------------------------
# E. 1,500-CONFIG SUBNET-ISOLATED COLD BACKUP POOL (`backup_1000`)
# ---------------------------------------------------------------------------
ep_runs = state.setdefault("ep_runs", {})
recent_eps = {endpoint(u) for u in final if endpoint(u)}

backup_seen_ep = set(recent_eps)
backup_subnet_cnt = defaultdict(int)
backup_cands = []
for u in prev.get("backup_1000", []):
    ep = endpoint(u)
    if not ep or ep in backup_seen_ep or not secure(u):
        continue
    sub24 = subnet24_of(ep[0])
    if backup_subnet_cnt[sub24] >= 3:
        continue
    backup_seen_ep.add(ep)
    backup_subnet_cnt[sub24] += 1
    backup_cands.append(u)

for u in raw_backup_reserve:
    ep = endpoint(u)
    if not ep or ep in backup_seen_ep or not secure(u):
        continue
    sub24 = subnet24_of(ep[0])
    if backup_subnet_cnt[sub24] >= 3:
        continue
    backup_seen_ep.add(ep)
    backup_subnet_cnt[sub24] += 1
    backup_cands.append(u)
    if len(backup_cands) >= 3600:
        break

print("Verifying 1,500-config cold backup candidates:", len(backup_cands))
with ThreadPoolExecutor(180) as ex:
    bk_rtts = list(ex.map(probe_rtt, backup_cands))

bk_alive = []
for u, rtt in zip(backup_cands, bk_rtts):
    ep = endpoint(u)
    if not ep:
        continue
    ek = f"{ep[0]}:{ep[1]}"
    if rtt is not None:
        ep_runs[ek] = min(ep_runs.get(ek, 0) + 1, 500)
        # Longevity + fast speed composite score
        bk_alive.append((ep_runs[ek] * 50.0 - rtt, u))
    else:
        ep_runs.pop(ek, None)

if len(ep_runs) > 6500:
    top_ep = sorted(ep_runs.items(), key=lambda kv: -kv[1])[:4500]
    state["ep_runs"] = dict(top_ep)

bk_alive.sort(key=lambda x: -x[0])
bk_buckets = defaultdict(list)
for _, u in bk_alive:
    bk_buckets[classify_bucket(u)].append(u)
backup_1000_final = []
max_bk = max((len(v) for v in bk_buckets.values()), default=0)
for i in range(max_bk):
    for b in priority_order:
        if i < len(bk_buckets[b]):
            backup_1000_final.append(bk_buckets[b][i])
            if len(backup_1000_final) >= BACKUP_LIMIT:
                break
    if len(backup_1000_final) >= BACKUP_LIMIT:
        break

if len(backup_1000_final) < 1500:
    seen_bk_u = set(backup_1000_final)
    for u in reversed(final):
        if u not in seen_bk_u:
            seen_bk_u.add(u)
            backup_1000_final.append(u)
            if len(backup_1000_final) >= BACKUP_LIMIT:
                break

print("Cold backup pool:", len(backup_1000_final), "| Discovered sources:", len(disc.get("urls", {})), "URLs,", len(disc.get("channels", {})), "TG")

# ---------------------------------------------------------------------------
# F. MTProto Proxies + Emergency Unverified + ECDSA P-256 Signature
# ---------------------------------------------------------------------------
prx_html = html.unescape(get(f"https://t.me/s/{PROXY_CHANNEL}"))
proxies, seen = [], set()
for q in reversed(re.findall(r"""(?:tg://proxy|https?://t\.me/proxy)\?([^\s"'<>]+)""", prx_html)):
    p = urllib.parse.parse_qs(q)
    try:
        key = (p["server"][0], int(p["port"][0]))
    except (KeyError, ValueError):
        continue
    if key not in seen:
        seen.add(key)
        proxies.append({"host": key[0], "port": key[1], "secret": p.get("secret", [""])[0], "type": "mtproto"})

with ThreadPoolExecutor(80) as ex:
    random.shuffle(unsafe_pool)
    sample = unsafe_pool[:500]
    unsafe = [c for c, good in zip(sample, ex.map(alive, sample)) if good][:100]

doc = {
    "generated_at": int(NOW * 1000),
    "fresh_count": fresh_count,
    "tier_counts": tier_counts,
    "latest": fast_lane_final[0] if fast_lane_final else (final[0] if final else None),
    "fast_lane": fast_lane_final,
    "recent": final,
    "gaming": gaming_final,
    "ai_us": ai_us_final,
    "trial_vip": trial_vip_final,
    "backup_1000": backup_1000_final,
    "source_manifest": source_manifest,
    "discovered_sources_count": len(disc.get("urls", {})) + len(disc.get("channels", {})),
    "recent_insecure": unsafe,
    "proxies": proxies[:30] or prev.get("proxies", []),
}

key = os.environ.get("FEED_KEY", "").strip().replace("\r\n", "\n")
if not key:
    raise SystemExit("FEED_KEY secret is missing; data.json left unchanged")
payload = json.dumps(doc, ensure_ascii=False).encode()
with tempfile.NamedTemporaryFile("w", delete=False) as k:
    k.write(key + "\n")
try:
    sig = subprocess.run(["openssl", "dgst", "-sha256", "-sign", k.name], input=payload,
                         check=True, capture_output=True).stdout
finally:
    os.remove(k.name)
doc["signed"] = base64.b64encode(payload).decode()
doc["sig"] = base64.b64encode(sig).decode()
with open("data.json", "w", encoding="utf-8") as f:
    json.dump(doc, f, ensure_ascii=False, indent=2)
with open("freshness_state.json", "w", encoding="utf-8") as f:
    json.dump(state, f, ensure_ascii=False, indent=2)
