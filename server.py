#!/usr/bin/env python3
"""Reddit-MCP ohne API-Schlüssel: liest Reddit über die öffentlichen RSS-Feeds.

Reddit vergibt seit Ende 2025 keine API-Apps mehr per Selbstbedienung, und
reddit-mcp-buddy kann ohne Schlüssel nicht suchen. Die RSS-Feeds gehen ohne
Anmeldung: Suche, Subreddit-Listen und Threads mit Kommentaren. Es fehlen nur
Scores und Kommentarzahlen.

Ohne Abhängigkeiten (nur Standardbibliothek), spricht MCP über stdio.
Eintrag (user-scope): claude mcp add reddit -s user -- python3 <pfad>/server.py
"""

import html
import json
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET

UA = "linux:reddit-mcp-rss:1.0 (persoenliche Recherche)"
NS = {"a": "http://www.w3.org/2005/Atom"}
BASE = "https://www.reddit.com"
MIN_ABSTAND = 6.0     # Sekunden zwischen zwei Anfragen (anonym drosselt Reddit schnell)
CACHE_SEK = 900       # 15 min
MAX_WARTEN = 100      # so lange insgesamt bei 429 nachfassen

_cache = {}
_letzte = 0.0


def log(msg):
    print(f"[reddit-rss] {msg}", file=sys.stderr, flush=True)


def hole(url):
    global _letzte
    jetzt = time.time()
    if url in _cache and jetzt - _cache[url][0] < CACHE_SEK:
        return _cache[url][1]
    gewartet = 0
    versuch = 0
    while True:
        pause = MIN_ABSTAND - (time.time() - _letzte)
        if pause > 0:
            time.sleep(pause)
        _letzte = time.time()
        req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "application/atom+xml"})
        try:
            daten = urllib.request.urlopen(req, timeout=30).read()
            _cache[url] = (time.time(), daten)
            return daten
        except urllib.error.HTTPError as e:
            if e.code == 429 and gewartet < MAX_WARTEN:
                versuch += 1
                w = min(int(e.headers.get("Retry-After") or 0) or 15 * versuch, MAX_WARTEN - gewartet, 45)
                log(f"429, warte {w}s ({url})")
                time.sleep(w)
                gewartet += w
                continue
            if e.code == 404:
                raise RuntimeError("Nicht gefunden (404). Subreddit oder Post-ID prüfen.")
            if e.code == 403:
                raise RuntimeError("Reddit verweigert den Zugriff (403). Privates oder gesperrtes Subreddit?")
            if e.code == 429:
                raise RuntimeError("Reddit drosselt gerade (429). In ein bis zwei Minuten nochmal versuchen.")
            raise RuntimeError(f"HTTP {e.code} von Reddit")


def klartext(s):
    s = html.unescape(s or "")
    s = re.sub(r"<br\s*/?>|</p>|</li>", "\n", s)
    s = re.sub(r"<[^>]+>", " ", s)
    s = html.unescape(s)
    s = re.sub(r"\[link\]|\[comments\]", "", s)
    s = re.sub(r"[ \t]+", " ", s)
    s = re.sub(r"\n\s*\n+", "\n", s)
    return s.strip()


def eintraege(daten):
    root = ET.fromstring(daten)
    out = []
    for e in root.findall("a:entry", NS):
        link = e.find("a:link", NS)
        cat = e.find("a:category", NS)
        out.append({
            "titel": e.findtext("a:title", "", NS),
            "link": link.get("href") if link is not None else "",
            "datum": (e.findtext("a:published", "", NS) or e.findtext("a:updated", "", NS))[:16].replace("T", " "),
            "autor": e.findtext("a:author/a:name", "", NS),
            "sub": cat.get("label") if cat is not None else "",
            "text": klartext(e.findtext("a:content", "", NS)),
        })
    return out


def liste(posts, snippet):
    if not posts:
        return "Keine Treffer."
    zeilen = []
    for i, p in enumerate(posts, 1):
        text = re.sub(r"\s*submitted by /u/\S+\s*$", "", p["text"]).strip()
        zeilen.append(f"{i}. {p['titel']}\n   {p['sub']} · {p['autor']} · {p['datum']}\n   {p['link']}")
        if snippet and text:
            zeilen.append("   " + (text[:snippet] + ("…" if len(text) > snippet else "")).replace("\n", " "))
    return "\n".join(zeilen)


def _int(v, std, lo, hi):
    try:
        return max(lo, min(hi, int(v)))
    except (TypeError, ValueError):
        return std


def search_reddit(a):
    q = (a.get("query") or "").strip()
    if not q:
        raise RuntimeError("query fehlt")
    subs = [s.strip().removeprefix("r/") for s in (a.get("subreddits") or []) if s.strip()]
    params = {
        "q": q,
        "sort": a.get("sort") or "relevance",
        "t": a.get("time") or "all",
        "limit": _int(a.get("limit"), 25, 1, 100),
    }
    if subs:
        params["restrict_sr"] = "on"
        url = f"{BASE}/r/{'+'.join(subs)}/search.rss?" + urllib.parse.urlencode(params)
    else:
        url = f"{BASE}/search.rss?" + urllib.parse.urlencode(params)
    posts = eintraege(hole(url))
    kopf = f"Reddit-Suche „{q}“" + (f" in r/{'+'.join(subs)}" if subs else "") + f" ({len(posts)} Treffer, über RSS: keine Scores)"
    return kopf + "\n\n" + liste(posts, 300)


def browse_subreddit(a):
    sub = (a.get("subreddit") or "").strip().removeprefix("r/")
    if not sub:
        raise RuntimeError("subreddit fehlt")
    sort = a.get("sort") or "hot"
    params = {"limit": _int(a.get("limit"), 25, 1, 100)}
    if sort in ("top", "controversial"):
        params["t"] = a.get("time") or "week"
    url = f"{BASE}/r/{sub}/{sort}/.rss?" + urllib.parse.urlencode(params)
    posts = eintraege(hole(url))
    return f"r/{sub} · {sort} ({len(posts)} Posts, über RSS: keine Scores)\n\n" + liste(posts, 200)


def get_post_details(a):
    url = (a.get("url") or "").strip()
    pid = (a.get("post_id") or "").strip()
    sub = (a.get("subreddit") or "").strip().removeprefix("r/")
    if url:
        m = re.search(r"/comments/([a-z0-9]+)", url)
        if not m:
            m = re.search(r"redd\.it/([a-z0-9]+)", url)
        if not m:
            raise RuntimeError("Kein Reddit-Post-Link erkannt")
        pid = m.group(1)
        ms = re.search(r"/r/([^/]+)/", url)
        sub = sub or (ms.group(1) if ms else "")
    if not pid:
        raise RuntimeError("url oder post_id angeben")
    pfad = f"/r/{sub}/comments/{pid}/" if sub else f"/comments/{pid}/"
    params = {"limit": _int(a.get("comment_limit"), 100, 1, 500), "sort": a.get("comment_sort") or "top"}
    alle = eintraege(hole(f"{BASE}{pfad}.rss?" + urllib.parse.urlencode(params)))
    if not alle:
        return "Post nicht gefunden."
    post, kommentare = alle[0], alle[1:]
    text = re.sub(r"\s*submitted by /u/\S+\s*$", "", post["text"]).strip()
    out = [f"{post['titel']}", f"{post['sub']} · {post['autor']} · {post['datum']}", post["link"], "", text or "(kein Text)", "",
           f"Kommentare ({len(kommentare)}, flach ohne Antwortstruktur, sortiert: {params['sort']}):"]
    for k in kommentare:
        out.append(f"\n[{k['autor']} · {k['datum']}] {k['text']}")
    return "\n".join(out)


WERKZEUGE = {
    "search_reddit": (search_reddit, "Reddit durchsuchen (ganz Reddit oder bestimmte Subreddits). Liefert Titel, Subreddit, Autor, Datum, Link und Textanfang. Ohne Scores (RSS).", {
        "query": {"type": "string", "description": "Suchbegriff"},
        "subreddits": {"type": "array", "items": {"type": "string"}, "description": "Subreddits ohne r/, z. B. [\"GTNH\"]; leer = ganz Reddit"},
        "sort": {"type": "string", "enum": ["relevance", "hot", "top", "new", "comments"], "default": "relevance"},
        "time": {"type": "string", "enum": ["hour", "day", "week", "month", "year", "all"], "default": "all"},
        "limit": {"type": "number", "default": 25, "minimum": 1, "maximum": 100},
    }, ["query"]),
    "get_post_details": (get_post_details, "Einen Reddit-Post mit Text und Kommentaren lesen (bis 500 Kommentare, flach). url ODER post_id angeben.", {
        "url": {"type": "string", "description": "Link zum Post"},
        "post_id": {"type": "string", "description": "Post-ID, z. B. 1unfjac"},
        "subreddit": {"type": "string", "description": "Subreddit zur post_id (optional)"},
        "comment_limit": {"type": "number", "default": 100, "minimum": 1, "maximum": 500},
        "comment_sort": {"type": "string", "enum": ["top", "best", "new", "controversial", "old", "qa"], "default": "top"},
    }, []),
    "browse_subreddit": (browse_subreddit, "Posts eines Subreddits auflisten (hot, new, top, rising, controversial).", {
        "subreddit": {"type": "string", "description": "Subreddit ohne r/, auch 'all' oder 'popular'"},
        "sort": {"type": "string", "enum": ["hot", "new", "top", "rising", "controversial"], "default": "hot"},
        "time": {"type": "string", "enum": ["hour", "day", "week", "month", "year", "all"], "default": "week"},
        "limit": {"type": "number", "default": 25, "minimum": 1, "maximum": 100},
    }, ["subreddit"]),
}

ANLEITUNG = ("Reddit lesen ohne API-Schlüssel über RSS. Typisch: search_reddit mit subreddits, dann get_post_details "
             "für die interessanten Threads. Keine Scores oder Kommentarzahlen. Reddit drosselt anonyme Abrufe: "
             "der Server wartet bei 429 selbst und nimmt Pausen zwischen Anfragen, mehrere Threads also nacheinander abrufen.")


def antwort(mid, result=None, error=None):
    msg = {"jsonrpc": "2.0", "id": mid}
    if error is not None:
        msg["error"] = error
    else:
        msg["result"] = result
    sys.stdout.write(json.dumps(msg, ensure_ascii=False) + "\n")
    sys.stdout.flush()


def bearbeite(msg):
    methode, mid, params = msg.get("method"), msg.get("id"), msg.get("params") or {}
    if methode == "initialize":
        antwort(mid, {
            "protocolVersion": params.get("protocolVersion") or "2025-06-18",
            "capabilities": {"tools": {}},
            "serverInfo": {"name": "reddit-rss", "version": "1.0.0"},
            "instructions": ANLEITUNG,
        })
    elif methode == "ping":
        antwort(mid, {})
    elif methode == "tools/list":
        antwort(mid, {"tools": [
            {"name": n, "description": d, "inputSchema": {"type": "object", "properties": p, "required": r}}
            for n, (_, d, p, r) in WERKZEUGE.items()
        ]})
    elif methode == "tools/call":
        name = params.get("name")
        if name not in WERKZEUGE:
            antwort(mid, error={"code": -32602, "message": f"Unbekanntes Werkzeug: {name}"})
            return
        try:
            text = WERKZEUGE[name][0](params.get("arguments") or {})
            antwort(mid, {"content": [{"type": "text", "text": text}]})
        except Exception as e:
            log(f"{name}: {e}")
            antwort(mid, {"content": [{"type": "text", "text": f"Fehler: {e}"}], "isError": True})
    elif mid is not None:
        antwort(mid, error={"code": -32601, "message": f"Methode nicht unterstützt: {methode}"})


def main():
    for zeile in sys.stdin:
        zeile = zeile.strip()
        if not zeile:
            continue
        try:
            msg = json.loads(zeile)
        except json.JSONDecodeError:
            continue
        for m in (msg if isinstance(msg, list) else [msg]):
            bearbeite(m)


if __name__ == "__main__":
    main()
