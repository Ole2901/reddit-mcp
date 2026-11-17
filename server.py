#!/usr/bin/env python3
"""Reddit-MCP ohne API-Schlüssel: liest Reddit über die öffentlichen RSS-Feeds
und weicht auf Reddit-Archive aus, wenn Reddit blockt.

Reddit vergibt seit Ende 2025 keine API-Apps mehr per Selbstbedienung, und
reddit-mcp-buddy kann ohne Schlüssel nicht suchen. Die RSS-Feeds gehen ohne
Anmeldung: Suche, Subreddit-Listen und Threads mit Kommentaren. Es fehlen nur
Scores und Kommentarzahlen.

Seit 1.1 (2026-11-18): Drosselt oder sperrt Reddit die eigene Internetadresse
(429, 404 mit leerem Kontingent, 403-Sperrseite), holt der Server dieselben Daten
sparsam aus dem öffentlichen Reddit-Archiv Arctic Shift
(arctic-shift.photon-reddit.com): fast live, Suche nur innerhalb eines
Subreddits, Threads mit Antwortbaum, Scores beim Einlesen eingefroren.
PullPush ist bewusst nicht dabei: Es lehnt Abrufe durch Agenten ausdrücklich ab
(Antwort am 18.11.2026: „does not provide free scraping resources for agents“).
Nach einer Sperre fragt der Server 30 Minuten lang gar nicht erst bei Reddit
(Datei im Cache-Ordner), damit die Sperre nicht länger wird.

Ohne Abhängigkeiten (nur Standardbibliothek), spricht MCP über stdio.
Eintrag (user-scope): claude mcp add reddit -s user -- python3 <pfad>/server.py
"""

import datetime as dt
import html
import json
import os
import pathlib
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET

UA = "linux:reddit-mcp-rss:1.1 (persoenliche Recherche)"
UA_ARCHIV = "reddit-mcp/1.1 (persoenliche Recherche, wenige Abrufe)"
NS = {"a": "http://www.w3.org/2005/Atom"}
BASE = "https://www.reddit.com"
ARCTIC = "https://arctic-shift.photon-reddit.com/api"
MIN_ABSTAND = 6.0       # Sekunden zwischen zwei Reddit-Anfragen (anonym drosselt Reddit schnell)
ARCHIV_ABSTAND = 4.0    # Sekunden zwischen zwei Archiv-Anfragen (Arctic Shift bremst sonst)
CACHE_SEK = 900         # 15 min
MAX_WARTEN = 30         # bei 429 nur kurz nachfassen, langes Nachhaken verlängert die Sperre
SPERRE_SEK = 1800       # nach einer Sperre so lange nur die Archive fragen
SPERR_DATEI = pathlib.Path(os.environ.get("XDG_CACHE_HOME") or (pathlib.Path.home() / ".cache")) / "reddit-mcp" / "sperre.txt"
ZEIT_TAGE = {"hour": 1 / 24, "day": 1, "week": 7, "month": 31, "year": 365}

_cache = {}
_letzte = {}


class Gesperrt(RuntimeError):
    """Reddit blockt die eigene Adresse, also auf die Archive ausweichen."""


class ArchivTimeout(RuntimeError):
    """Arctic Shift bricht die Abfrage ab (meist die Volltextsuche)."""


def log(msg):
    print(f"[reddit-rss] {msg}", file=sys.stderr, flush=True)


def _warte(host, abstand):
    pause = abstand - (time.time() - _letzte.get(host, 0.0))
    if pause > 0:
        time.sleep(pause)
    _letzte[host] = time.time()


def _zahl(s, std=None):
    try:
        return float(s)
    except (TypeError, ValueError):
        return std


def sperre_seit():
    try:
        seit = float(SPERR_DATEI.read_text().strip())
    except (OSError, ValueError):
        return 0.0
    return seit if time.time() - seit < SPERRE_SEK else 0.0


def sperre_setzen(grund):
    log(f"Reddit blockt ({grund}), {SPERRE_SEK // 60} min nur Archive")
    try:
        SPERR_DATEI.parent.mkdir(parents=True, exist_ok=True)
        SPERR_DATEI.write_text(str(time.time()))
    except OSError:
        pass


def sperre_loeschen():
    try:
        SPERR_DATEI.unlink()
    except OSError:
        pass


def hole(url):
    """Reddit-RSS holen. Wirft Gesperrt, wenn Reddit die Adresse blockt."""
    jetzt = time.time()
    if url in _cache and jetzt - _cache[url][0] < CACHE_SEK:
        return _cache[url][1]
    seit = sperre_seit()
    if seit:
        raise Gesperrt(f"Reddit blockt seit {dt.datetime.fromtimestamp(seit):%H:%M}, Pause bis {dt.datetime.fromtimestamp(seit + SPERRE_SEK):%H:%M}")
    gewartet = 0
    versuch = 0
    while True:
        _warte("reddit", MIN_ABSTAND)
        req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "application/atom+xml"})
        try:
            daten = urllib.request.urlopen(req, timeout=30).read()
            _cache[url] = (time.time(), daten)
            if SPERR_DATEI.exists():
                sperre_loeschen()
            return daten
        except urllib.error.HTTPError as e:
            kontingent_leer = _zahl(e.headers.get("x-ratelimit-remaining"), 1.0) <= 0
            if e.code == 429 and gewartet < MAX_WARTEN:
                versuch += 1
                w = min(int(_zahl(e.headers.get("Retry-After"), 0)) or 10 * versuch, MAX_WARTEN - gewartet)
                log(f"429, warte {w}s ({url})")
                time.sleep(w)
                gewartet += w
                continue
            if e.code == 429 or (e.code == 404 and kontingent_leer):
                sperre_setzen(f"HTTP {e.code}")
                raise Gesperrt(f"Reddit drosselt die eigene Adresse (HTTP {e.code})")
            if e.code == 403:
                kopf = e.read(3000).lower()
                if b"<html" in kopf or b"<body" in kopf or b"blocked" in kopf:
                    raise Gesperrt("Reddit zeigt eine Sperrseite (403)")
                raise RuntimeError("Reddit verweigert den Zugriff (403). Privates oder gesperrtes Subreddit?")
            if e.code == 404:
                raise RuntimeError("Nicht gefunden (404). Subreddit oder Post-ID prüfen.")
            raise RuntimeError(f"HTTP {e.code} von Reddit")
        except urllib.error.URLError as e:
            raise Gesperrt(f"Reddit nicht erreichbar ({e.reason})")


def hole_json(url):
    """Arctic Shift holen. Bei „slow down“ nicht nachhaken, sondern melden."""
    jetzt = time.time()
    if url in _cache and jetzt - _cache[url][0] < CACHE_SEK:
        return _cache[url][1]
    letzter = "keine Antwort"
    for versuch in range(2):
        if versuch:
            time.sleep(6)
        _warte("arctic", ARCHIV_ABSTAND)
        req = urllib.request.Request(url, headers={"User-Agent": UA_ARCHIV, "Accept": "application/json"})
        try:
            daten = json.loads(urllib.request.urlopen(req, timeout=45).read())
        except urllib.error.HTTPError as e:
            try:
                daten = json.loads(e.read(3000))
            except ValueError:
                daten = {"error": f"HTTP {e.code}"}
            if e.code >= 500:
                letzter = f"HTTP {e.code}"
                continue
        except (urllib.error.URLError, TimeoutError, ValueError) as e:
            letzter = str(getattr(e, "reason", e))
            continue
        fehler = daten.get("error") if isinstance(daten, dict) else None
        if fehler:
            if re.search(r"timeout|slow down|rate limit", str(fehler), re.I):
                raise ArchivTimeout(f"Arctic Shift bricht die Abfrage ab („{fehler}“)")
            raise RuntimeError(f"Arctic Shift: {fehler}")
        _cache[url] = (time.time(), daten)
        return daten
    raise RuntimeError(f"Arctic Shift nicht erreichbar: {letzter}")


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


def _datum(ts):
    try:
        return dt.datetime.fromtimestamp(float(ts), dt.timezone.utc).strftime("%Y-%m-%d %H:%M")
    except (TypeError, ValueError, OSError):
        return ""


def _post_aus_archiv(p):
    sub = p.get("subreddit") or ""
    pid = p.get("id") or ""
    link = p.get("permalink") or ""
    if link.startswith("/"):
        link = BASE + link
    return {
        "titel": p.get("title") or "",
        "link": link or f"{BASE}/r/{sub}/comments/{pid}/",
        "datum": _datum(p.get("created_utc")),
        "zeit": _zahl(p.get("created_utc"), 0.0),
        "autor": "/u/" + (p.get("author") or "?"),
        "sub": "r/" + sub,
        "text": klartext(p.get("selftext") or ""),
        "score": p.get("score"),
        "kommentare": p.get("num_comments"),
    }


def liste(posts, snippet):
    if not posts:
        return "Keine Treffer."
    zeilen = []
    for i, p in enumerate(posts, 1):
        text = re.sub(r"\s*submitted by /u/\S+\s*$", "", p["text"]).strip()
        extra = ""
        if p.get("score") is not None:
            extra += f" · Score {p['score']}"
        if p.get("kommentare") is not None:
            extra += f" · {p['kommentare']} Kommentare"
        zeilen.append(f"{i}. {p['titel']}\n   {p['sub']} · {p['autor']} · {p['datum']}{extra}\n   {p['link']}")
        if snippet and text:
            zeilen.append("   " + (text[:snippet] + ("…" if len(text) > snippet else "")).replace("\n", " "))
    return "\n".join(zeilen)


def _int(v, std, lo, hi):
    try:
        return max(lo, min(hi, int(v)))
    except (TypeError, ValueError):
        return std


def _after(zeit):
    tage = ZEIT_TAGE.get(zeit or "all")
    return int(time.time() - tage * 86400) if tage else None


def _archiv_hinweis(grund):
    return (f"Quelle: Reddit-Archiv Arctic Shift, weil {grund}. "
            "Scores und Kommentarzahlen stammen vom Einlesen ins Archiv und sind meist zu niedrig.")


def _sortiere(posts, sort, limit):
    eindeutig = list({p["link"]: p for p in posts}.values())
    if sort in ("top", "hot"):
        eindeutig.sort(key=lambda p: p.get("score") or 0, reverse=True)
    elif sort == "comments":
        eindeutig.sort(key=lambda p: p.get("kommentare") or 0, reverse=True)
    else:
        eindeutig.sort(key=lambda p: p.get("zeit") or 0, reverse=True)
    return eindeutig[:limit]


def archiv_suche(q, subs, limit, zeit, sort):
    if not subs:
        raise RuntimeError("Reddit blockt gerade, und das Archiv sucht nur innerhalb von Subreddits. "
                           "Bitte subreddits angeben, z. B. [\"Monitors\", \"buildapc\"].")
    after = _after(zeit)
    posts, hinweise, ok = [], [], 0
    volltext = True
    for s in subs:
        if volltext:
            params = {"subreddit": s, "query": q, "limit": min(limit, 100), "sort": "desc"}
            if after:
                params["after"] = after
            try:
                d = hole_json(f"{ARCTIC}/posts/search?" + urllib.parse.urlencode(params))
                posts.extend(_post_aus_archiv(p) for p in d.get("data") or [])
                ok += 1
                continue
            except ArchivTimeout:
                volltext = False   # fällt meist für alle Subs aus, also gleich durchblättern
            except RuntimeError as e:
                hinweise.append(f"r/{s}: {e}")
                continue
        try:
            treffer, gesehen, bis = archiv_scan(s, q, after)
            posts.extend(treffer)
            ok += 1
            hinweise.append(f"r/{s}: Volltextsuche des Archivs fällt gerade aus, deshalb nur die neuesten {gesehen} Posts "
                            f"durchgesehen (zurück bis {bis or '?'}), ältere Threads fehlen")
        except RuntimeError as e:
            hinweise.append(f"r/{s}: {e}")
    if not ok:
        raise RuntimeError("Reddit blockt, und das Archiv antwortet gerade nicht. " + " ".join(hinweise))
    return _sortiere(posts, sort, limit), hinweise


def archiv_scan(sub, q, after, seiten=4):
    """Ersatz für die Volltextsuche: neueste Posts holen und selbst filtern."""
    woerter = [w.lower() for w in re.findall(r"[\w\-]+", q)]
    treffer, gesehen, before, aeltester = [], 0, None, None
    for _ in range(seiten):
        params = {"subreddit": sub, "limit": 100, "sort": "desc"}
        if before:
            params["before"] = before
        if after:
            params["after"] = after
        daten = hole_json(f"{ARCTIC}/posts/search?" + urllib.parse.urlencode(params)).get("data") or []
        if not daten:
            break
        for p in daten:
            text = f"{p.get('title') or ''} {p.get('selftext') or ''}".lower()
            if all(w in text for w in woerter):
                treffer.append(_post_aus_archiv(p))
        gesehen += len(daten)
        aeltester = min(_zahl(p.get("created_utc"), 0.0) for p in daten)
        before = int(aeltester)
        if len(daten) < 100:
            break
    return treffer, gesehen, _datum(aeltester)[:10] if aeltester else None


def search_reddit(a):
    q = (a.get("query") or "").strip()
    if not q:
        raise RuntimeError("query fehlt")
    subs = [s.strip().removeprefix("r/") for s in (a.get("subreddits") or []) if s.strip()]
    quelle = a.get("quelle") or "auto"
    limit = _int(a.get("limit"), 25, 1, 100)
    sort = a.get("sort") or "relevance"
    zeit = a.get("time") or "all"
    ort = f" in r/{'+'.join(subs)}" if subs else ""
    grund = "die Quelle „archiv“ gewählt war"
    if quelle != "archiv":
        params = {"q": q, "sort": sort, "t": zeit, "limit": limit}
        if subs:
            params["restrict_sr"] = "on"
            url = f"{BASE}/r/{'+'.join(subs)}/search.rss?" + urllib.parse.urlencode(params)
        else:
            url = f"{BASE}/search.rss?" + urllib.parse.urlencode(params)
        try:
            posts = eintraege(hole(url))
            return f"Reddit-Suche „{q}“{ort} ({len(posts)} Treffer, über RSS: keine Scores)\n\n" + liste(posts, 300)
        except Gesperrt as e:
            if quelle == "reddit":
                raise RuntimeError(str(e))
            grund = str(e)
    posts, hinweise = archiv_suche(q, subs, limit, zeit, sort)
    kopf = f"Reddit-Suche „{q}“{ort} ({len(posts)} Treffer, neueste zuerst)\n{_archiv_hinweis(grund)}"
    if hinweise:
        kopf += "\n" + "\n".join(hinweise)
    return kopf + "\n\n" + liste(posts, 300)


def browse_subreddit(a):
    sub = (a.get("subreddit") or "").strip().removeprefix("r/")
    if not sub:
        raise RuntimeError("subreddit fehlt")
    sort = a.get("sort") or "hot"
    quelle = a.get("quelle") or "auto"
    limit = _int(a.get("limit"), 25, 1, 100)
    grund = "die Quelle „archiv“ gewählt war"
    if quelle != "archiv":
        params = {"limit": limit}
        if sort in ("top", "controversial"):
            params["t"] = a.get("time") or "week"
        url = f"{BASE}/r/{sub}/{sort}/.rss?" + urllib.parse.urlencode(params)
        try:
            posts = eintraege(hole(url))
            return f"r/{sub} · {sort} ({len(posts)} Posts, über RSS: keine Scores)\n\n" + liste(posts, 200)
        except Gesperrt as e:
            if quelle == "reddit":
                raise RuntimeError(str(e))
            grund = str(e)
    params = {"subreddit": sub, "limit": 100 if sort == "top" else limit, "sort": "desc"}
    if sort == "top":
        params["after"] = _after(a.get("time") or "week")
    d = hole_json(f"{ARCTIC}/posts/search?" + urllib.parse.urlencode(params))
    posts = _sortiere([_post_aus_archiv(p) for p in d.get("data") or []], "top" if sort == "top" else "new", limit)
    art = "nach Score" if sort == "top" else "neueste zuerst"
    return f"r/{sub} ({len(posts)} Posts, {art})\n{_archiv_hinweis(grund)}\n\n" + liste(posts, 200)


def _baum(knoten, tiefe=0, out=None):
    out = [] if out is None else out
    for k in knoten or []:
        if not isinstance(k, dict) or k.get("kind") == "more":
            continue
        d = k["data"] if isinstance(k.get("data"), dict) else k
        if d.get("body") is not None:
            out.append((tiefe, d))
        rep = d.get("replies")
        if isinstance(rep, dict):
            rep = (rep.get("data") or {}).get("children") or []
        if isinstance(rep, list):
            _baum(rep, tiefe + 1, out)
    return out


def archiv_post(pid, limit, grund):
    d = hole_json(f"{ARCTIC}/posts/ids?ids={pid}")
    if not d.get("data"):
        return "Post weder bei Reddit noch im Archiv gefunden."
    post = _post_aus_archiv(d["data"][0])
    t = hole_json(f"{ARCTIC}/comments/tree?" + urllib.parse.urlencode({"link_id": pid, "limit": limit}))
    kommentare = _baum(t.get("data") or [])[:limit]
    extra = f" · Score {post['score']}" if post.get("score") is not None else ""
    out = [post["titel"], f"{post['sub']} · {post['autor']} · {post['datum']}{extra}", post["link"],
           _archiv_hinweis(grund), "", post["text"] or "(kein Text)", "",
           f"Kommentare ({len(kommentare)}, eingerückt nach Antwortebene):"]
    for tiefe, k in kommentare:
        einzug = "  " * min(tiefe, 6)
        score = f" · Score {k.get('score')}" if k.get("score") is not None else ""
        text = klartext(k.get("body") or "").replace("\n", "\n" + einzug + "  ")
        out.append(f"\n{einzug}[/u/{k.get('author') or '?'} · {_datum(k.get('created_utc'))}{score}] {text}")
    return "\n".join(out)


def get_post_details(a):
    url = (a.get("url") or "").strip()
    pid = (a.get("post_id") or "").strip()
    sub = (a.get("subreddit") or "").strip().removeprefix("r/")
    quelle = a.get("quelle") or "auto"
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
    limit = _int(a.get("comment_limit"), 100, 1, 500)
    grund = "die Quelle „archiv“ gewählt war"
    if quelle != "archiv":
        pfad = f"/r/{sub}/comments/{pid}/" if sub else f"/comments/{pid}/"
        params = {"limit": limit, "sort": a.get("comment_sort") or "top"}
        try:
            alle = eintraege(hole(f"{BASE}{pfad}.rss?" + urllib.parse.urlencode(params)))
        except Gesperrt as e:
            if quelle == "reddit":
                raise RuntimeError(str(e))
            return archiv_post(pid, limit, str(e))
        if not alle:
            return "Post nicht gefunden."
        post, kommentare = alle[0], alle[1:]
        text = re.sub(r"\s*submitted by /u/\S+\s*$", "", post["text"]).strip()
        out = [f"{post['titel']}", f"{post['sub']} · {post['autor']} · {post['datum']}", post["link"], "", text or "(kein Text)", "",
               f"Kommentare ({len(kommentare)}, flach ohne Antwortstruktur, sortiert: {params['sort']}):"]
        for k in kommentare:
            out.append(f"\n[{k['autor']} · {k['datum']}] {k['text']}")
        return "\n".join(out)
    return archiv_post(pid, limit, grund)


QUELLE = {"type": "string", "enum": ["auto", "reddit", "archiv"], "default": "auto",
          "description": "auto = erst Reddit, bei Sperre das Archiv Arctic Shift; reddit = nur Reddit; archiv = gleich Arctic Shift (mit Score, braucht subreddits)"}

WERKZEUGE = {
    "search_reddit": (search_reddit, "Reddit durchsuchen (ganz Reddit oder bestimmte Subreddits). Liefert Titel, Subreddit, Autor, Datum, Link und Textanfang. Über RSS ohne Scores; blockt Reddit, kommen die Treffer aus Reddit-Archiven (mit eingefrorenen Scores).", {
        "query": {"type": "string", "description": "Suchbegriff"},
        "subreddits": {"type": "array", "items": {"type": "string"}, "description": "Subreddits ohne r/, z. B. [\"GTNH\"]; leer = ganz Reddit. Im Archiv sind Subreddits deutlich aktueller."},
        "sort": {"type": "string", "enum": ["relevance", "hot", "top", "new", "comments"], "default": "relevance"},
        "time": {"type": "string", "enum": ["hour", "day", "week", "month", "year", "all"], "default": "all"},
        "limit": {"type": "number", "default": 25, "minimum": 1, "maximum": 100},
        "quelle": QUELLE,
    }, ["query"]),
    "get_post_details": (get_post_details, "Einen Reddit-Post mit Text und Kommentaren lesen (bis 500 Kommentare). url ODER post_id angeben. Über RSS flach, aus dem Archiv mit Antwortebenen und Scores.", {
        "url": {"type": "string", "description": "Link zum Post"},
        "post_id": {"type": "string", "description": "Post-ID, z. B. 1unfjac"},
        "subreddit": {"type": "string", "description": "Subreddit zur post_id (optional)"},
        "comment_limit": {"type": "number", "default": 100, "minimum": 1, "maximum": 500},
        "comment_sort": {"type": "string", "enum": ["top", "best", "new", "controversial", "old", "qa"], "default": "top"},
        "quelle": QUELLE,
    }, []),
    "browse_subreddit": (browse_subreddit, "Posts eines Subreddits auflisten (hot, new, top, rising, controversial). Aus dem Archiv nur neueste oder top.", {
        "subreddit": {"type": "string", "description": "Subreddit ohne r/, auch 'all' oder 'popular'"},
        "sort": {"type": "string", "enum": ["hot", "new", "top", "rising", "controversial"], "default": "hot"},
        "time": {"type": "string", "enum": ["hour", "day", "week", "month", "year", "all"], "default": "week"},
        "limit": {"type": "number", "default": 25, "minimum": 1, "maximum": 100},
        "quelle": QUELLE,
    }, ["subreddit"]),
}

ANLEITUNG = ("Reddit lesen ohne API-Schlüssel über RSS. Typisch: search_reddit mit subreddits, dann get_post_details "
             "für die interessanten Threads. Über RSS keine Scores oder Kommentarzahlen. Blockt Reddit die eigene Adresse, "
             "kommen die Daten automatisch aus dem Archiv Arctic Shift (fast live, Suche nur mit subreddits), "
             "die Antwort sagt das dann in der Kopfzeile. Wenige Abrufe nacheinander, nicht parallel: "
             "auch das Archiv bremst bei vielen Abrufen.")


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
            "serverInfo": {"name": "reddit-rss", "version": "1.1.0"},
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
