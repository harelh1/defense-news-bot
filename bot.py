#!/usr/bin/env python3
"""
בוט חדשות ביטחון / אופטיקה / תקציבים ביטחוניים -> תמצית וסיכום בעברית לטלגרם.

Pipeline (each run):
  1. Collect items from Google News RSS searches, GDELT and direct RSS feeds.
  2. Drop already-seen / old items, keyword pre-filter, pick top candidates.
  3. Resolve real article URLs and extract article text.
  4. ONE Gemini call: decide relevance + write Hebrew headline & summary.
  5. Send relevant items to Telegram, save state (state/seen.json).

Usage:
  python bot.py                 normal run
  python bot.py --dry-run       print messages instead of sending, don't save state
  python bot.py --no-llm        only show which candidates would be sent to the AI
  python bot.py --test-telegram send a test message and exit
"""
import argparse
import hashlib
import html
import json
import logging
import os
import re
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import parse_qsl, quote_plus, urlencode, urlparse, urlunparse

import feedparser
import requests
import yaml

try:
    import trafilatura
except ImportError:  # pragma: no cover
    trafilatura = None
try:
    from googlenewsdecoder import gnewsdecoder
except ImportError:  # pragma: no cover
    gnewsdecoder = None
try:
    from zoneinfo import ZoneInfo
    IL_TZ = ZoneInfo("Asia/Jerusalem")
except Exception:  # pragma: no cover
    IL_TZ = timezone(timedelta(hours=2))

ROOT = Path(__file__).resolve().parent
STATE_FILE = ROOT / "state" / "seen.json"
UTC = timezone.utc
UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/131.0 Safari/537.36")

log = logging.getLogger("bot")
session = requests.Session()
session.headers.update({"User-Agent": UA, "Accept-Language": "en-US,en;q=0.9,he;q=0.8"})

CATEGORY_LABEL = {
    "israel": "🇮🇱 ישראל – ביטחון ורכש",
    "optics": "🔭 אופטיקה ביטחונית",
    "budgets": "💰 תקציבים ביטחוניים",
}


# ----------------------------------------------------------------- utilities
def load_dotenv():
    p = ROOT / ".env"
    if not p.exists():
        return
    for line in p.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        os.environ.setdefault(k.strip(), v.strip().strip('"').strip("'"))


def now():
    return datetime.now(UTC)


def h(s):
    return hashlib.sha1(s.encode("utf-8")).hexdigest()[:16]


def norm_url(url):
    try:
        p = urlparse(url.strip())
        q = [(k, v) for k, v in parse_qsl(p.query)
             if not k.lower().startswith("utm_") and k.lower() not in ("fbclid", "gclid", "ocid", "cmpid")]
        return urlunparse((p.scheme.lower(), p.netloc.lower().removeprefix("www."),
                           p.path.rstrip("/"), "", urlencode(q), ""))
    except Exception:
        return url


def norm_title(t):
    t = re.sub(r"\s+[-|–—]\s+[^-|–—]{2,40}$", "", t or "")  # drop " - Publisher"
    t = re.sub(r"[^\w\s]", " ", t.lower())
    return re.sub(r"\s+", " ", t).strip()


def strip_html(s, limit=600):
    s = re.sub(r"<[^>]+>", " ", s or "")
    s = html.unescape(re.sub(r"\s+", " ", s)).strip()
    return s[:limit]


def struct_to_dt(st):
    if not st:
        return None
    try:
        return datetime(*st[:6], tzinfo=UTC)
    except Exception:
        return None


def make_item(title, url, source, published, snippet, origin, always=False):
    return {
        "title": (title or "").strip(),
        "url": (url or "").strip(),
        "source": (source or "").strip(),
        "published": published,
        "snippet": snippet or "",
        "origin": origin,
        "always": always,
        "text": "",
    }


def item_keys(item):
    keys = []
    if item["url"]:
        keys.append("u:" + h(norm_url(item["url"])))
    nt = norm_title(item["title"])
    if len(nt) > 15:
        keys.append("t:" + h(nt))
    return keys


def fetch_feed(url):
    r = session.get(url, timeout=25)
    r.raise_for_status()
    return feedparser.parse(r.content)


# ------------------------------------------------------------------- sources
def collect_google(cfg):
    g = cfg["sources"].get("google_news", {})
    if not g.get("enabled", True):
        return []
    items, window, throttled = [], g.get("window", "when:1d"), 0
    for ed in g["editions"]:
        for q in cfg["query_sets"].get(ed["queries"], []):
            if throttled >= 3:
                break
            url = (f"https://news.google.com/rss/search?q={quote_plus(q + ' ' + window)}"
                   f"&hl={ed['hl']}&gl={ed['gl']}&ceid={ed['ceid']}")
            try:
                feed = fetch_feed(url)
            except Exception as e:
                log.warning("Google News failed (%s / %s): %s", ed["ceid"], q[:40], str(e)[:80])
                if "429" in str(e):
                    throttled += 1
                    time.sleep(10)
                continue
            for e in feed.entries:
                src = (e.get("source") or {}).get("title", "")
                title = e.get("title", "")
                if src and title.endswith(" - " + src):
                    title = title[: -len(src) - 3]
                items.append(make_item(title, e.get("link"), src,
                                       struct_to_dt(e.get("published_parsed")), "", "google"))
            time.sleep(1.0)
    if throttled >= 3:
        log.warning("Google News is throttling – skipped remaining queries this run")
    log.info("Google News: %d items", len(items))
    return items


def collect_gdelt(cfg):
    g = cfg["sources"].get("gdelt", {})
    if not g.get("enabled"):
        return []
    items = []
    deadline = time.time() + g.get("time_budget_sec", 120)  # GDELT can be very slow
    for q in g.get("queries", []):
        data = None
        for attempt in range(2):
            if time.time() > deadline:
                log.info("GDELT time budget reached")
                break
            time.sleep(7 + attempt * 8)  # GDELT allows ~1 request / 5 sec, be generous
            try:
                r = session.get("https://api.gdeltproject.org/api/v2/doc/doc", timeout=25, params={
                    "query": q, "mode": "ArtList", "format": "json",
                    "maxrecords": g.get("max_records", 75), "timespan": g.get("timespan", "3h"),
                    "sort": "DateDesc"})
            except Exception as e:
                log.warning("GDELT failed (%s): %s", q[:40], e)
                continue
            try:
                data = json.loads(r.text, strict=False)
                break
            except ValueError:
                if "limit requests" not in r.text:
                    log.warning("GDELT non-JSON answer for %s: %s", q[:40], r.text[:150].replace("\n", " "))
                    break
        if not data:
            continue
        for a in data.get("articles", []) or []:
            try:
                dt = datetime.strptime(a.get("seendate", ""), "%Y%m%dT%H%M%SZ").replace(tzinfo=UTC)
            except ValueError:
                dt = None
            items.append(make_item(a.get("title"), a.get("url"), a.get("domain"), dt, "", "gdelt"))
    log.info("GDELT: %d items", len(items))
    return items


def collect_rss(cfg):
    feeds = cfg["sources"].get("rss", []) or []
    items = []

    def one(f):
        out = []
        try:
            feed = fetch_feed(f["url"])
        except Exception as e:
            log.warning("RSS failed (%s): %s", f.get("name"), e)
            return out
        for e in feed.entries[:60]:
            dt = struct_to_dt(e.get("published_parsed") or e.get("updated_parsed"))
            out.append(make_item(e.get("title"), e.get("link"), f.get("name"), dt,
                                 strip_html(e.get("summary", "")), "rss", bool(f.get("always"))))
        return out

    with ThreadPoolExecutor(8) as ex:
        for res in ex.map(one, feeds):
            items.extend(res)
    log.info("RSS: %d items", len(items))
    return items


# ---------------------------------------------------------------- pre-filter
class Matcher:
    def __init__(self, terms):
        parts = []
        for t in terms or []:
            t = str(t)
            esc = re.escape(t)
            # Latin terms: whole word. Hebrew terms: substring (Hebrew prefixes ה/ב/ל/ו...).
            parts.append(rf"(?<!\w){esc}(?!\w)" if re.search(r"[A-Za-z0-9]", t) else esc)
        self.rx = re.compile("|".join(parts), re.I) if parts else None

    def __call__(self, text):
        return bool(self.rx and self.rx.search(text))


def score_item(item, m):
    text = f"{item['title']} {item['snippet']}"
    isr, dfn, opt, bud = m["israel"](text), m["defense"](text), m["optics"](text), m["budgets"](text)
    mil = m["military"](text)
    score = 0
    if isr and dfn:
        score += 3
    elif isr:
        score += 1
    if opt and mil:  # optics only counts in a military / defense context
        score += 2
    if bud:
        score += 2
    # Items from focused search queries are always candidates (the AI filters them);
    # Google results get a small priority bonus, GDELT (noisier) none.
    targeted = item["origin"] in ("google", "gdelt")
    candidate = score >= 2 or item["always"] or targeted
    return candidate, score + (1 if item["origin"] == "google" or item["always"] else 0)


# ------------------------------------------------------------ article text
def resolve_google_url(url):
    if "news.google.com" not in url or gnewsdecoder is None:
        return url
    try:
        res = gnewsdecoder(url)
        if (res.get("success") or res.get("status")) and res.get("decoded_url"):
            return res["decoded_url"]
    except Exception as e:
        log.debug("decode failed: %s", e)
    return url


def extract_text(page_html):
    if trafilatura is not None:
        try:
            t = trafilatura.extract(page_html, include_comments=False, include_tables=False)
            if t:
                return t
        except Exception:
            pass
    paras = re.findall(r"<p[^>]*>(.*?)</p>", page_html, flags=re.S | re.I)
    return strip_html(" ".join(paras), 20000)


def enrich(item, max_chars):
    item["url"] = resolve_google_url(item["url"])
    if "news.google.com" in item["url"]:
        return item
    try:
        r = session.get(item["url"], timeout=15)
        if r.ok and "html" in r.headers.get("content-type", "").lower():
            if not r.encoding or r.encoding.lower() == "iso-8859-1":
                r.encoding = r.apparent_encoding
            item["text"] = (extract_text(r.text) or "")[:max_chars]
    except Exception as e:
        log.debug("fetch failed %s: %s", item["url"], e)
    return item


# ----------------------------------------------------------------------- LLM
SYSTEM_PROMPT = """You are a senior defense-industry news analyst writing for an Israeli reader.
You receive a batch of news items in any language. For EACH item decide whether it is relevant
according to the reader's interests below, then write in fluent, professional Hebrew.

READER INTERESTS:
{interests}

RULES:
- relevant=true only if the item clearly matches one of the 3 categories. When in doubt -> false.
- category: "israel", "optics" or "budgets" (pick the best fit).
- duplicate=true if the item reports the same event as an earlier relevant item in this batch,
  or as one of the RECENTLY SENT stories listed. Duplicates need no Hebrew text.
- For relevant, non-duplicate items:
  * headline_he: תמצית הידיעה – 1-2 sentences in Hebrew: who, what, how much, where.
  * summary_he: סיכום הכתבה – 3-7 sentences in Hebrew (bullet lines starting with "• " are fine)
    covering the key facts: parties, systems/products, amounts, dates, context and significance.
    Use only facts from the provided text. If only the headline is available, write 1-2 sentences
    and end with "(הסיכום מבוסס על הכותרת בלבד)".
  * Use the accepted Hebrew names: אלביט מערכות, רפאל, התעשייה האווירית, משרד הביטחון, נאט״ו וכו׳.
    Keep product names in English if no common Hebrew name exists.
  * CRITICAL: NEVER put the ASCII double-quote character (") inside any text value – it breaks the
    JSON and cuts the text. In Hebrew abbreviations ALWAYS use the Hebrew gershayim character ״
    (U+05F4), e.g. צה״ל, מנכ״ל, סמנכ״ל, רמטכ״ל, נאט״ו, מל״ט, ארה״ב, and the geresh ׳ (U+05F3)
    instead of an apostrophe. For quotations use „ ” or single quotes.
- For irrelevant items return only id and relevant=false.
- Return a JSON array with one object per item, in the same order."""

RESPONSE_SCHEMA = {
    "type": "ARRAY",
    "items": {
        "type": "OBJECT",
        "properties": {
            "id": {"type": "STRING"},
            "relevant": {"type": "BOOLEAN"},
            "duplicate": {"type": "BOOLEAN"},
            "category": {"type": "STRING", "enum": ["israel", "optics", "budgets"]},
            "headline_he": {"type": "STRING"},
            "summary_he": {"type": "STRING"},
        },
        "required": ["id", "relevant"],
        "propertyOrdering": ["id", "relevant", "duplicate", "category", "headline_he", "summary_he"],
    },
}


class QuotaError(RuntimeError):
    pass


def call_gemini(api_key, models, system, user):
    errors, quota_only = [], True
    body = {
        "systemInstruction": {"parts": [{"text": system}]},
        "contents": [{"role": "user", "parts": [{"text": user}]}],
        "generationConfig": {"temperature": 0.2, "responseMimeType": "application/json",
                             "responseSchema": RESPONSE_SCHEMA},
    }
    for model in models:
        url = f"https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent"
        for attempt in range(2):
            try:
                r = requests.post(url, json=body, timeout=240,
                                  headers={"x-goog-api-key": api_key, "Content-Type": "application/json"})
            except requests.RequestException as e:
                errors.append(f"{model}: {e}")
                quota_only = False
                continue
            if r.status_code == 200:
                try:
                    data = r.json()
                    parts = data["candidates"][0]["content"]["parts"]
                    text = "".join(p.get("text", "") for p in parts if not p.get("thought"))
                    return model, json.loads(text)
                except (KeyError, IndexError, ValueError) as e:
                    errors.append(f"{model}: bad response ({e})")
                    quota_only = False
                    break
            errors.append(f"{model}: HTTP {r.status_code} {r.text[:200]}")
            if r.status_code != 429:
                quota_only = False
            if r.status_code in (500, 503) and attempt == 0:
                time.sleep(15)
                continue
            break
        log.warning("Gemini %s failed: %s", model, errors[-1] if errors else "?")
    msg = " | ".join(errors)
    raise QuotaError(msg) if quota_only else RuntimeError(msg)


def build_user_prompt(batch, recent_sent):
    lines = ["RECENTLY SENT STORIES (already sent to the reader – any item about the same event "
             "must be marked duplicate=true, even if from another source, language or with new minor details):"]
    lines += [f"- {s['h']}" for s in recent_sent[-60:]] or ["- (none)"]
    lines.append("\nITEMS:")
    for it in batch:
        pub = it["published"].strftime("%Y-%m-%d %H:%M UTC") if it["published"] else "unknown"
        body = it["text"] or it["snippet"] or "(no article text – headline only)"
        lines.append(f'<item id="{it["id"]}">\nTITLE: {it["title"]}\nSOURCE: {it["source"]} '
                     f'({urlparse(it["url"]).netloc})\nDATE: {pub}\nTEXT:\n{body}\n</item>')
    return "\n".join(lines)


# ------------------------------------------------------------ duplicate check
def _grams(text):
    t = re.sub(r"[^\w\s]", " ", (text or "").lower())
    t = re.sub(r"\s+", " ", t).strip()
    return {t[i:i + 3] for i in range(len(t) - 2)}


def _numbers(text):
    return set(re.findall(r"\d+(?:[.,]\d+)?", text or ""))


def similarity(a, b):
    """Character-trigram overlap (robust to Hebrew prefixes like ה/ב/ל/ו)."""
    ga, gb = _grams(a), _grams(b)
    if not ga or not gb:
        return 0.0
    return len(ga & gb) / min(len(ga), len(gb))


def find_duplicate(headline_he, title, records, threshold=0.6):
    """Return the already-sent record this story duplicates, or None."""
    nums = _numbers(headline_he)
    for rec in reversed(records):
        if title and rec.get("t") and similarity(title, rec["t"]) >= 0.85:
            return rec
        if similarity(headline_he, rec.get("h", "")) >= threshold:
            rec_nums = _numbers(rec.get("h", ""))
            if nums and rec_nums and not (nums & rec_nums):
                continue  # different amounts/numbers -> probably a different deal
            return rec
    return None


def sent_records(state):
    """Normalise state['sent'] (older versions stored plain strings)."""
    recs = []
    for s in state.get("sent", []):
        recs.append(s if isinstance(s, dict) else {"h": str(s), "t": "", "ts": ""})
    cutoff = (now() - timedelta(days=4)).isoformat()
    state["sent"] = [r for r in recs if not r.get("ts") or r["ts"] >= cutoff]
    return state["sent"]


# ------------------------------------------------------------------ telegram
def output_looks_ok(res):
    """Reject truncated AI answers (e.g. headline cut at a stray quote, empty summary)."""
    headline = (res.get("headline_he") or "").strip()
    summary = (res.get("summary_he") or "").strip()
    return len(headline) >= 20 and len(headline.split()) >= 4 and len(summary) >= 40


def format_message(item, res):
    cat = CATEGORY_LABEL.get(res.get("category"), "🛡️ ביטחון")
    headline = html.escape(res.get("headline_he", "").strip() or item["title"])
    summary = html.escape(res.get("summary_he", "").strip())[:3200]
    when = ""
    if item["published"]:
        when = " · " + item["published"].astimezone(IL_TZ).strftime("%d.%m.%Y %H:%M")
    source = html.escape(item["source"] or urlparse(item["url"]).netloc)
    url = html.escape(item["url"], quote=True)
    return (f"{cat}\n\n<b>{headline}</b>\n\n📝 <b>סיכום:</b>\n{summary}\n\n"
            f"📰 {source}{when}\n🔗 <a href=\"{url}\">לכתבה המקורית</a>")


def tg_send(token, chat_id, text):
    for _ in range(3):
        try:
            r = requests.post(f"https://api.telegram.org/bot{token}/sendMessage", timeout=30, json={
                "chat_id": chat_id, "text": text, "parse_mode": "HTML",
                "link_preview_options": {"is_disabled": True}})
        except requests.exceptions.ReadTimeout:
            # The request reached Telegram and may have been delivered – don't resend (duplicate risk).
            log.warning("Telegram read timeout – assuming delivered")
            return True
        except requests.RequestException as e:
            log.error("Telegram error: %s", type(e).__name__)
            time.sleep(3)
            continue
        if r.status_code == 429:
            time.sleep(int(r.json().get("parameters", {}).get("retry_after", 5)) + 1)
            continue
        if not r.ok:
            log.error("Telegram HTTP %s: %s", r.status_code, r.text[:300])
        return r.ok
    return False


def send_all(token, chat_ids, text):
    ok = False
    for cid in chat_ids:
        ok = tg_send(token, cid, text) or ok
        time.sleep(1.1)
    return ok


# --------------------------------------------------------------------- state
def load_state():
    if not STATE_FILE.exists():
        return None
    try:
        return json.loads(STATE_FILE.read_text(encoding="utf-8"))
    except Exception:
        log.warning("state file unreadable – starting fresh")
        return {"seen": {}, "sent": []}


def save_state(state, keep_sent):
    cutoff = (now() - timedelta(days=10)).isoformat()
    state["seen"] = {k: v for k, v in state["seen"].items() if v >= cutoff}
    state["sent"] = state["sent"][-max(keep_sent, 150):]
    state["fail"] = dict(list(state.get("fail", {}).items())[-300:])
    STATE_FILE.parent.mkdir(exist_ok=True)
    STATE_FILE.write_text(json.dumps(state, ensure_ascii=False, indent=0), encoding="utf-8")


# ---------------------------------------------------------------------- main
def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--no-llm", action="store_true")
    ap.add_argument("--test-telegram", action="store_true")
    ap.add_argument("--max", type=int, default=None, help="override max candidates")
    args = ap.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.reconfigure(encoding="utf-8")
        except Exception:
            pass
    load_dotenv()
    cfg = yaml.safe_load((ROOT / "config.yaml").read_text(encoding="utf-8"))
    st = cfg.get("settings", {})

    token = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
    chat_ids = [c.strip() for c in os.environ.get("TELEGRAM_CHAT_ID", "").split(",") if c.strip()]
    chat_ids = list(dict.fromkeys(chat_ids))  # same ID twice -> would get every message twice
    api_key = os.environ.get("GEMINI_API_KEY", "").strip()
    models = [m.strip() for m in os.environ.get("GEMINI_MODEL", "").split(",") if m.strip()] \
        or st.get("models", ["gemini-2.5-flash"])

    if args.test_telegram:
        if not token or not chat_ids:
            sys.exit("חסר TELEGRAM_BOT_TOKEN או TELEGRAM_CHAT_ID")
        ok = send_all(token, chat_ids, "✅ <b>הבוט מחובר!</b>\nמכאן יגיעו ידיעות על ביטחון, אופטיקה ותקציבים ביטחוניים.")
        sys.exit(0 if ok else 1)

    if not args.no_llm and not api_key:
        sys.exit("חסר GEMINI_API_KEY")
    if not args.no_llm and not args.dry_run and (not token or not chat_ids):
        sys.exit("חסר TELEGRAM_BOT_TOKEN או TELEGRAM_CHAT_ID")

    state = load_state()
    first_run = state is None
    state = state or {"seen": {}, "sent": []}
    seen = state["seen"]
    ts = now().isoformat()

    # 1. collect
    items = collect_rss(cfg) + collect_google(cfg) + collect_gdelt(cfg)

    # 2. dedupe / age / pre-filter
    records = sent_records(state)  # stories already sent (last 4 days)
    max_age = timedelta(hours=st.get("first_run_hours", 4) if first_run else st.get("max_age_hours", 36))
    matchers = {k: Matcher(v) for k, v in cfg.get("keywords", {}).items()}
    for k in ("israel", "defense", "optics", "military", "budgets"):
        matchers.setdefault(k, Matcher([]))

    batch_keys, candidates, skipped = set(), [], 0
    for it in items:
        if not it["title"] or not it["url"]:
            continue
        keys = item_keys(it)
        if any(k in seen or k in batch_keys for k in keys):
            continue
        batch_keys.update(keys)
        too_old = it["published"] and now() - it["published"] > max_age
        is_cand, score = score_item(it, matchers)
        same_as_sent = any(r.get("t") and similarity(it["title"], r["t"]) >= 0.85 for r in records)
        if too_old or not is_cand or same_as_sent:
            for k in keys:
                seen[k] = ts
            skipped += 1
            continue
        it["score"], it["keys"] = score, keys
        candidates.append(it)

    candidates.sort(key=lambda x: (x["score"], x["published"] or datetime.min.replace(tzinfo=UTC)),
                    reverse=True)
    limit = args.max or st.get("max_candidates_per_run", 30)
    batch = candidates[:limit]
    log.info("collected=%d skipped=%d candidates=%d -> processing %d",
             len(items), skipped, len(candidates), len(batch))

    if args.no_llm:
        for it in batch:
            print(f"[{it['score']}] {it['origin']:6} | {it['source'][:22]:22} | {it['title'][:110]}")
        return

    if not batch:
        if not args.dry_run:
            save_state(state, st.get("recent_sent_memory", 60))
        return

    # 3. resolve URLs + fetch article text
    with ThreadPoolExecutor(6) as ex:
        batch = list(ex.map(lambda it: enrich(it, st.get("article_chars", 4000)), batch))
    final = []
    for it in batch:  # second de-dup with the real URL
        k = "u:" + h(norm_url(it["url"]))
        if k in seen or (k in batch_keys and k not in it["keys"]):
            for kk in it["keys"]:
                seen[kk] = ts
            continue
        batch_keys.add(k)
        it["keys"].append(k)
        final.append(it)
    for i, it in enumerate(final, 1):
        it["id"] = f"a{i}"
    log.info("with article text: %d/%d", sum(1 for x in final if x["text"]), len(final))

    # 4. AI
    system = SYSTEM_PROMPT.format(interests=cfg.get("interests", ""))
    user = build_user_prompt(final, records)
    try:
        model, results = call_gemini(api_key, models, system, user)
    except QuotaError as e:
        log.warning("כל המודלים חסומים כרגע (מכסה). ננסה בריצה הבאה. %s", str(e)[:300])
        if not args.dry_run:
            save_state(state, st.get("recent_sent_memory", 60))
        return
    except RuntimeError as e:
        log.error("Gemini error: %s", e)
        if not args.dry_run:
            save_state(state, st.get("recent_sent_memory", 60))
        sys.exit(1)
    log.info("model=%s results=%d", model, len(results))
    by_id = {r.get("id"): r for r in results if isinstance(r, dict)}

    # 5. send
    sent_count = 0
    fails = state.setdefault("fail", {})
    for it in final:
        res = by_id.get(it["id"])
        if res is None:
            continue  # model skipped it -> retry next run
        ok = True
        wants_send = res.get("relevant") and not res.get("duplicate")
        if wants_send and not output_looks_ok(res):
            # Broken/truncated AI output: never send it. Retry next run, give up after 2 tries.
            fk = it["keys"][0]
            fails[fk] = fails.get(fk, 0) + 1
            log.warning("bad AI output (try %d) for: %s | headline=%r",
                        fails[fk], it["title"][:80], res.get("headline_he", "")[:40])
            if fails[fk] < 2:
                continue
            fails.pop(fk, None)
            wants_send = False
        if wants_send:
            dup = find_duplicate(res["headline_he"], it["title"], records)
            if dup:
                log.info("duplicate skipped: %s  ==  %s", res["headline_he"][:70], dup.get("h", "")[:70])
                wants_send = False
        if wants_send:
            msg = format_message(it, res)
            if args.dry_run:
                print("\n" + "=" * 60 + "\n" + msg)
            else:
                ok = send_all(token, chat_ids, msg)
            if ok:
                sent_count += 1
                records.append({"h": res["headline_he"][:200], "t": it["title"][:200], "ts": ts})
        if ok:
            fails.pop(it["keys"][0], None)
            for k in it["keys"]:
                seen[k] = ts
    log.info("sent %d messages", sent_count)
    if not args.dry_run:
        save_state(state, st.get("recent_sent_memory", 60))


if __name__ == "__main__":
    main()
