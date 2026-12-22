#!/usr/bin/env python3
"""Reddit-MCP 2.0: Reddit lesen ohne Reddit-API.

Warum so (Stand 19.11.2026):
- Reddit hat die RSS-Feeds am 13.11.2026 abgeschaltet (Antwort seitdem 404
  „Not Found“ mit x-ratelimit-remaining 0), die JSON-Endpunkte antworten mit
  403, neue API-Zugänge gibt es seit 31.10.2026 nicht mehr, die öffentliche
  Data API endet im März 2027. Direkt bei Reddit geht für uns also nichts mehr.
- Lesen läuft deshalb über das öffentliche Reddit-Archiv Arctic Shift
  (arctic-shift.photon-reddit.com): fast live (Minuten), ganzer Antwortbaum,
  Scores nach etwa 36 Stunden echt. Laut Doku sind „a couple requests per
  second“ in Ordnung, deshalb parallel mit kurzer Taktung.
- Finden: Seit Juli 2024 lässt Reddit nur noch Google crawlen. Bing und
  DuckDuckGo kennen Reddit-Threads nur bis Mitte 2024. Aktuelle Suche geht
  über Google per Serper (google.serper.dev, Schlüssel in
  ~/.config/reddit-mcp/serper-key oder SERPER_API_KEY). Ohne Schlüssel:
  DuckDuckGo (alter Index, drosselt schnell) und die Archiv-Suche innerhalb
  von Subreddits (wechselhaft, bremst bei vielen Abfragen).

Ohne Abhängigkeiten (nur Standardbibliothek), spricht MCP über stdio und
bearbeitet mehrere Werkzeugaufrufe gleichzeitig.
Eintrag (user-scope): claude mcp add reddit -s user -- python3 -I <pfad>/server.py
"""

import concurrent.futures as cf
import datetime as dt
import hashlib
import html
import json
import os
import pathlib
import re
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

VERSION = "2.2.0"
UA_ARCHIV = f"reddit-mcp/{VERSION} (persoenliche Recherche)"
UA_WEB = "Mozilla/5.0 (X11; Linux x86_64) reddit-mcp"
ARCTIC = "https://arctic-shift.photon-reddit.com/api"
SERPER = "https://google.serper.dev/search"
SERPAPI = "https://serpapi.com/search.json"
SERPAPI_KONTO = "https://serpapi.com/account.json"
DDG = "https://html.duckduckgo.com/html/"
BASE = "https://www.reddit.com"

CACHE_SEK = 900                 # 15 min
ARCHIV_TAKT = 0.35              # Sekunden zwischen zwei Archiv-Abrufen (knapp 3 pro Sekunde)
ARCHIV_GLEICHZEITIG = 3         # höchstens so viele Archiv-Abrufe auf einmal
DDG_TAKT = 12.0                 # DuckDuckGo sperrt schon bei 2 Abfragen in 6 s kurz (HTTP 202)
PAUSE_DDG = 900                 # nach einer DuckDuckGo-Sperre so lange nicht fragen
PAUSE_ARCHIV_SUCHE = {"posts": 1800, "kommentare": 180}   # nach „Timeout. Maybe slow down“ so lange ruhen lassen
# Die Post-Volltextsuche (query/title) bricht seit 18.11.2026 meist sofort ab, die Kommentarsuche läuft meist.
CACHE_DIR = pathlib.Path(os.environ.get("XDG_CACHE_HOME") or (pathlib.Path.home() / ".cache")) / "reddit-mcp"
SERPER_KEY_DATEI = pathlib.Path.home() / ".config" / "reddit-mcp" / "serper-key"
SERPER_FREI = 2500              # Gratis-Kontingent bei Serper, einmalig je Konto
SERPAPI_KEY_DATEI = pathlib.Path.home() / ".config" / "reddit-mcp" / "serpapi-key"
SERPAPI_FREI = 250             # Gratis bei SerpApi je Monat, höchstens 50 pro Stunde
WEB_CACHE_SEK = 7 * 86400      # Websuchen eine Woche auf Platte merken, für alle Chats (spart Guthaben)
MIN_GOOGLE = 3                 # liefert SerpApi weniger Reddit-Threads, fragt der Server zusätzlich Serper
# Gemessen 19.11.2026: Bei SerpApi kommen die meisten Reddit-Treffer als verschlüsselter google.com/goto-Link
# (Google zeigt Reddit-Threads oft in maschinell übersetzter Fassung). Ohne Auflösen blieben etwa 3 Threads je
# Suche, mit Auflösen 9 bis 10 wie bei Serper. Aufgelöst wird über die Weiterleitung von Google (302 mit Location),
# ohne ihr zu folgen: reddit.com wird dabei nicht abgefragt.
ZEIT_TAGE = {"hour": 1 / 24, "day": 1, "week": 7, "month": 31, "year": 365}
ZEIT_GOOGLE = {"hour": "qdr:h", "day": "qdr:d", "week": "qdr:w", "month": "qdr:m", "year": "qdr:y"}
ZEIT_DDG = {"day": "d", "week": "w", "month": "m", "year": "y", "hour": "d"}
POST_FELDER = "id,title,subreddit,author,created_utc,score,num_comments,selftext,url,link_flair_text"   # permalink und is_self lehnt fields= ab

_cache = {}
_cache_lock = threading.Lock()
_ausgabe_lock = threading.Lock()


def log(msg):
    print(f"[reddit-mcp] {msg}", file=sys.stderr, flush=True)


class Takt:
    """Mindestabstand zwischen Abrufen an einen Dienst, auch über Threads hinweg."""

    def __init__(self, sekunden, gleichzeitig=1):
        self.sekunden = sekunden
        self.lock = threading.Lock()
        self.naechster = 0.0
        self.slots = threading.Semaphore(gleichzeitig)

    def __enter__(self):
        self.slots.acquire()
        with self.lock:
            jetzt = time.time()
            start = max(jetzt, self.naechster)
            self.naechster = start + self.sekunden
        if start > jetzt:
            time.sleep(start - jetzt)
        return self

    def __exit__(self, *exc):
        self.slots.release()


TAKT_ARCHIV = Takt(ARCHIV_TAKT, ARCHIV_GLEICHZEITIG)
TAKT_DDG = Takt(DDG_TAKT)
TAKT_SERPER = Takt(0.2, 3)
TAKT_SERPAPI = Takt(1.0, 2)
TAKT_GOOGLE_LINK = Takt(0.25, 3)


class ArchivBremst(RuntimeError):
    """Arctic Shift bricht die Abfrage ab („Timeout. Maybe slow down a bit“)."""


# ---------- kleine Helfer ----------

def _zahl(s, std=None):
    try:
        return float(s)
    except (TypeError, ValueError):
        return std


def _int(v, std, lo, hi):
    try:
        return max(lo, min(hi, int(v)))
    except (TypeError, ValueError):
        return std


def _datum(ts):
    try:
        return dt.datetime.fromtimestamp(float(ts), dt.timezone.utc).strftime("%Y-%m-%d %H:%M")
    except (TypeError, ValueError, OSError):
        return ""


def _after(zeit):
    tage = ZEIT_TAGE.get(zeit or "all")
    return int(time.time() - tage * 86400) if tage else None


def klartext(s):
    s = html.unescape(s or "")
    s = re.sub(r"<br\s*/?>|</p>|</li>", "\n", s)
    s = re.sub(r"<[^>]+>", " ", s)
    s = html.unescape(s)
    s = re.sub(r"[ \t]+", " ", s)
    s = re.sub(r"\n\s*\n+", "\n", s)
    return s.strip()


def _kurz(text, n):
    text = (text or "").strip()
    return text if len(text) <= n else text[:n].rstrip() + "…"


def _subs(liste):
    out = []
    for s in liste or []:
        s = str(s).strip().removeprefix("/").removeprefix("r/").strip("/")
        if s and s not in out:
            out.append(s)
    return out


def _pause_datei(name):
    return CACHE_DIR / f"pause-{name}.txt"


def pause_bis(name):
    try:
        bis = float(_pause_datei(name).read_text().strip())
    except (OSError, ValueError):
        return 0.0
    return bis if bis > time.time() else 0.0


def pause_setzen(name, sekunden):
    try:
        CACHE_DIR.mkdir(parents=True, exist_ok=True)
        _pause_datei(name).write_text(str(time.time() + sekunden))
    except OSError:
        pass


def _uhr(ts):
    return dt.datetime.fromtimestamp(ts).strftime("%H:%M")


def _cache_hole(schluessel):
    with _cache_lock:
        eintrag = _cache.get(schluessel)
    if eintrag and time.time() - eintrag[0] < CACHE_SEK:
        return eintrag[1]
    return None


def _cache_setze(schluessel, wert):
    with _cache_lock:
        _cache[schluessel] = (time.time(), wert)


# ---------- Arctic Shift ----------

def archiv(pfad, params, suche=None):
    """Arctic Shift abfragen. suche="posts"/"kommentare": bei „slow down“ diese Suche eine Weile ruhen lassen."""
    url = f"{ARCTIC}/{pfad}?" + urllib.parse.urlencode({k: v for k, v in params.items() if v is not None})
    treffer = _cache_hole(url)
    if treffer is not None:
        return treffer
    if suche:
        bis = pause_bis(f"archiv-{suche}")
        if bis:
            raise ArchivBremst(f"{'Post' if suche == 'posts' else 'Kommentar'}suche des Archivs ruht nach einer Bremse bis {_uhr(bis)}")
    letzter = "keine Antwort"
    for versuch in range(3):
        with TAKT_ARCHIV:
            req = urllib.request.Request(url, headers={"User-Agent": UA_ARCHIV, "Accept": "application/json"})
            try:
                with urllib.request.urlopen(req, timeout=40) as r:
                    daten = json.loads(r.read())
            except urllib.error.HTTPError as e:
                if e.code == 429:
                    warte = min(_zahl(e.headers.get("X-RateLimit-Reset"), 5) or 5, 20)
                    log(f"Archiv 429, warte {warte:.0f}s")
                    time.sleep(warte)
                    letzter = "HTTP 429"
                    continue
                try:
                    daten = json.loads(e.read(5000))
                except ValueError:
                    daten = {"error": f"HTTP {e.code}"}
                if e.code >= 500:
                    letzter = f"HTTP {e.code}"
                    time.sleep(2)
                    continue
            except (urllib.error.URLError, TimeoutError, ValueError) as e:
                letzter = str(getattr(e, "reason", e))
                time.sleep(2)
                continue
        fehler = daten.get("error") if isinstance(daten, dict) else None
        if fehler:
            if re.search(r"timeout|slow down|rate limit", str(fehler), re.I):
                if suche:
                    pause_setzen(f"archiv-{suche}", PAUSE_ARCHIV_SUCHE[suche])
                    raise ArchivBremst(f"Arctic Shift bricht ab („{fehler}“)")
                # Threads und IDs sind leichte Abfragen: kurz warten und nochmal
                letzter = f"„{fehler}“"
                time.sleep(3 * (versuch + 1))
                continue
            raise RuntimeError(f"Arctic Shift: {fehler}")
        _cache_setze(url, daten)
        return daten
    raise ArchivBremst(f"Arctic Shift antwortet nicht ({letzter})")


def post_aus_archiv(p):
    sub = p.get("subreddit") or ""
    pid = p.get("id") or ""
    url = p.get("url") or ""
    return {
        "id": pid,
        "titel": html.unescape(p.get("title") or ""),
        "link": f"{BASE}/r/{sub}/comments/{pid}/",
        "datum": _datum(p.get("created_utc")),
        "zeit": _zahl(p.get("created_utc"), 0.0),
        "autor": p.get("author") or "?",
        "sub": sub,
        "text": klartext(p.get("selftext") or ""),
        "score": p.get("score"),
        "kommentare": p.get("num_comments"),
        "extern": "" if not url or f"/comments/{pid}" in url else url,
        "flair": p.get("link_flair_text") or "",
    }


def posts_nach_ids(ids):
    """Mehrere Posts in einem Abruf (bis 500 IDs)."""
    ids = [i for i in dict.fromkeys(ids) if i]
    out = {}
    for i in ids:
        p = _cache_hole("post:" + i)
        if p is not None:
            out[i] = p
    fehlen = [i for i in ids if i not in out]
    for start in range(0, len(fehlen), 400):
        teil = fehlen[start:start + 400]
        d = archiv("posts/ids", {"ids": ",".join(teil), "fields": POST_FELDER})
        for p in d.get("data") or []:
            post = post_aus_archiv(p)
            out[post["id"]] = post
            _cache_setze("post:" + post["id"], post)
    return out


# ---------- Suchmaschinen ----------

def _schluessel(env, datei):
    key = os.environ.get(env, "").strip()
    if key:
        return key
    try:
        return datei.read_text().strip()
    except OSError:
        return ""


def serper_key():
    return _schluessel("SERPER_API_KEY", SERPER_KEY_DATEI)


def serpapi_key():
    return _schluessel("SERPAPI_API_KEY", SERPAPI_KEY_DATEI)


def _monat():
    return dt.datetime.now(dt.timezone.utc).strftime("%Y-%m")


def _zaehler_datei(name):
    return CACHE_DIR / f"{name}-zaehler.json"


def verbraucht(name):
    """Serper zählt insgesamt, SerpApi je Monat."""
    try:
        d = json.loads(_zaehler_datei(name).read_text())
    except (OSError, ValueError):
        return 0
    if name == "serpapi" and d.get("monat") != _monat():
        return 0
    return int(d.get("genutzt", 0))


def serper_verbraucht():
    return verbraucht("serper")


_zaehler_lock = threading.Lock()


def _zaehlen(name, n):
    with _zaehler_lock:
        try:
            CACHE_DIR.mkdir(parents=True, exist_ok=True)
            d = {"genutzt": verbraucht(name) + n}
            if name == "serpapi":
                d["monat"] = _monat()
            _zaehler_datei(name).write_text(json.dumps(d))
        except OSError:
            pass


def _leer_name(dienst, key):
    return f"leer-{dienst}-{hashlib.sha256(key.encode()).hexdigest()[:10]}"


def _naechster_monat():
    jetzt = dt.datetime.now(dt.timezone.utc)
    jahr, monat = (jetzt.year + 1, 1) if jetzt.month == 12 else (jetzt.year, jetzt.month + 1)
    return dt.datetime(jahr, monat, 1, tzinfo=dt.timezone.utc).timestamp()


def web_cache_hole(schluessel):
    treffer = _cache_hole(schluessel)
    if treffer is not None:
        return treffer
    datei = CACHE_DIR / "suche" / (hashlib.sha256(schluessel.encode()).hexdigest()[:24] + ".json")
    try:
        if time.time() - datei.stat().st_mtime < WEB_CACHE_SEK:
            treffer = json.loads(datei.read_text())
            _cache_setze(schluessel, treffer)
            return treffer
    except (OSError, ValueError):
        pass
    return None


def web_cache_setze(schluessel, wert):
    _cache_setze(schluessel, wert)
    if not wert:
        return   # leere Ergebnisse nicht eine Woche festhalten
    try:
        ordner = CACHE_DIR / "suche"
        ordner.mkdir(parents=True, exist_ok=True)
        (ordner / (hashlib.sha256(schluessel.encode()).hexdigest()[:24] + ".json")).write_text(json.dumps(wert, ensure_ascii=False))
    except OSError:
        pass


def _site_teil(subs):
    if not subs:
        return "site:reddit.com"
    teile = [f"site:reddit.com/r/{s}" for s in subs]
    return teile[0] if len(teile) == 1 else "(" + " OR ".join(teile) + ")"


THREAD_RE = re.compile(r"reddit\.com/r/([A-Za-z0-9_]+)/comments/([a-z0-9]{4,10})")


def _google_treffer(liste):
    out = []
    for t in liste or []:
        m = THREAD_RE.search(t.get("link") or "")
        if m:
            out.append({"id": m.group(2), "sub": m.group(1), "titel": t.get("title") or "",
                        "snippet": t.get("snippet") or "", "quelle": "Google"})
    return out


class _KeinUmleiten(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None   # Weiterleitung nur lesen, nicht folgen


_OHNE_UMLEITUNG = urllib.request.build_opener(_KeinUmleiten)


def google_link_aufloesen(url):
    """google.com/goto- bzw. /url-Link in die Zieladresse übersetzen (ein Abruf bei Google, ohne zu folgen)."""
    schluessel = "goto:" + url
    ziel = _cache_hole(schluessel)
    if ziel is not None:
        return ziel
    ziel = ""
    req = urllib.request.Request(url, headers={"User-Agent": UA_WEB})
    with TAKT_GOOGLE_LINK:
        try:
            with _OHNE_UMLEITUNG.open(req, timeout=15) as r:
                ziel = r.headers.get("Location") or ""
        except urllib.error.HTTPError as e:
            if e.code in (301, 302, 303, 307, 308):
                ziel = e.headers.get("Location") or ""
        except (urllib.error.URLError, TimeoutError, ValueError):
            pass
    if ziel:
        _cache_setze(schluessel, ziel)   # leere Antwort (Google gibt bei /url manchmal 204) nicht merken
    return ziel


def _treffer_ziel(t):
    """Erst den goto-Link (leitet zuverlässig weiter), dann redirect_link (antwortet manchmal leer)."""
    kandidaten = [u for u in (t.get("link"), t.get("redirect_link")) if u and "google." in u]
    for u in kandidaten:
        ziel = google_link_aufloesen(u)
        if THREAD_RE.search(ziel):
            return ziel
    return ""


def _serpapi_treffer(liste):
    """Wie _google_treffer, löst aber verschlüsselte Google-Links von Reddit-Treffern auf."""
    eintraege = []
    for t in liste or []:
        link = t.get("link") or ""
        if THREAD_RE.search(link):
            eintraege.append((t, link))
        elif "reddit" in (t.get("source") or "").lower() or " : r/" in (t.get("title") or ""):
            eintraege.append((t, None))
    offen = [t for t, link in eintraege if link is None]
    if offen:
        with cf.ThreadPoolExecutor(max_workers=3) as ex:
            ziele = list(ex.map(_treffer_ziel, offen))
        aufgeloest = dict(zip((id(t) for t in offen), ziele))
        eintraege = [(t, link if link is not None else aufgeloest.get(id(t), "")) for t, link in eintraege]
    return _google_treffer([dict(t, link=link) for t, link in eintraege if link])


def _serper_abfrage(key, frage, tbs, num):
    if pause_bis(_leer_name("serper", key)):
        raise RuntimeError("Guthaben aufgebraucht")
    body = {"q": frage, "num": num}
    if tbs:
        body["tbs"] = tbs
    req = urllib.request.Request(SERPER, data=json.dumps(body).encode(), method="POST",
                                 headers={"X-API-KEY": key, "Content-Type": "application/json"})
    with TAKT_SERPER:
        try:
            with urllib.request.urlopen(req, timeout=30) as r:
                daten = json.loads(r.read())
        except urllib.error.HTTPError as e:
            text = e.read(500).decode("utf-8", "replace")
            if re.search(r"credit|quota|limit", text, re.I) or e.code == 402:
                pause_setzen(_leer_name("serper", key), 30 * 86400)
                raise RuntimeError(f"Guthaben aufgebraucht (HTTP {e.code}: {text[:100]})")
            if e.code in (401, 403):
                raise RuntimeError(f"Schlüssel abgelehnt (HTTP {e.code}: {text[:100]})")
            raise RuntimeError(f"HTTP {e.code}: {text[:100]}")
        except (urllib.error.URLError, TimeoutError) as e:
            raise RuntimeError(f"nicht erreichbar ({getattr(e, 'reason', e)})")
    _zaehlen("serper", int(daten.get("credits") or 1))
    return _google_treffer(daten.get("organic"))


def _serpapi_abfrage(key, frage, tbs, num):
    if pause_bis(_leer_name("serpapi", key)):
        raise RuntimeError(f"Monatskontingent aufgebraucht, wieder ab {dt.datetime.fromtimestamp(_naechster_monat()):%d.%m.}")
    stunde = pause_bis("serpapi-stunde")
    if stunde:
        raise RuntimeError(f"Stundenlimit erreicht, wieder ab {_uhr(stunde)}")
    params = {"engine": "google", "q": frage, "hl": "en", "gl": "us", "filter": 0, "api_key": key}
    if tbs:
        params["tbs"] = tbs
    req = urllib.request.Request(SERPAPI + "?" + urllib.parse.urlencode(params), headers={"Accept": "application/json"})
    with TAKT_SERPAPI:
        try:
            with urllib.request.urlopen(req, timeout=40) as r:
                daten = json.loads(r.read())
        except urllib.error.HTTPError as e:
            try:
                daten = json.loads(e.read(2000))
            except ValueError:
                daten = {"error": f"HTTP {e.code}"}
            daten.setdefault("_code", e.code)
        except (urllib.error.URLError, TimeoutError) as e:
            raise RuntimeError(f"nicht erreichbar ({getattr(e, 'reason', e)})")
    fehler = str(daten.get("error") or "")
    if fehler and not re.search(r"hasn't returned any results", fehler, re.I):
        if re.search(r"run out|no searches left|plan.*searches", fehler, re.I):
            pause_setzen(_leer_name("serpapi", key), _naechster_monat() - time.time())
            raise RuntimeError("Monatskontingent aufgebraucht")
        if daten.get("_code") == 429 or re.search(r"throughput|hourly|per hour", fehler, re.I):
            pause_setzen("serpapi-stunde", 3600)
            raise RuntimeError("Stundenlimit erreicht, 1 h Pause")
        if daten.get("_code") in (401, 403) or re.search(r"invalid api key", fehler, re.I):
            raise RuntimeError(f"Schlüssel abgelehnt ({fehler[:100]})")
        raise RuntimeError(fehler[:150])
    _zaehlen("serpapi", 1)
    return _serpapi_treffer(daten.get("organic_results"))


def google_suche(q, subs, zeit, anzahl, gruendlich=False):
    """Google erst über SerpApi (250 im Monat, kommen jeden Monat neu). Serper (2.500 einmalig) als Reserve:
    wenn SerpApi nicht geht, weniger als MIN_GOOGLE Threads bringt oder gruendlich=True.
    Liefert (Treffer, Dienst, Hinweise)."""
    frage = f"{_site_teil(subs)} {q}"
    tbs = ZEIT_GOOGLE.get(zeit)
    num = 20 if anzahl > 10 else 10
    schluessel = "google:" + json.dumps([frage, tbs, num, bool(gruendlich)])
    treffer = web_cache_hole(schluessel)
    if treffer is not None:
        return treffer, "Google, gespeichert", []
    k_api, k_ser = serpapi_key(), serper_key()
    if not k_api and not k_ser:
        raise RuntimeError("weder SerpApi- noch Serper-Schlüssel eingerichtet")
    hinweise, treffer, dienste = [], [], []
    if k_api:
        try:
            treffer = _serpapi_abfrage(k_api, frage, tbs, num)
            dienste.append("SerpApi")
        except RuntimeError as e:
            hinweise.append(f"SerpApi: {e}")
    if k_ser and (gruendlich or len(treffer) < MIN_GOOGLE):
        try:
            mehr = _serper_abfrage(k_ser, frage, tbs, num)
            ids = {t["id"] for t in treffer}
            treffer += [t for t in mehr if t["id"] not in ids]
            dienste.append("Serper")
            grund = "gründlich" if gruendlich else (f"SerpApi brachte nur {len(ids)} Threads" if "SerpApi" in dienste else "SerpApi ging nicht")
            hinweise.append(f"Serper-Reserve genutzt ({grund}), {serper_verbraucht()} von {SERPER_FREI} verbraucht")
        except RuntimeError as e:
            hinweise.append(f"Serper: {e}")
    if not dienste:
        raise RuntimeError("; ".join(hinweise))
    web_cache_setze(schluessel, treffer)
    return treffer, "Google über " + " + ".join(dienste), hinweise


def ddg_suche(q, subs, zeit):
    bis = pause_bis("ddg")
    if bis:
        raise RuntimeError(f"DuckDuckGo hat gesperrt, Pause bis {_uhr(bis)}")
    form = {"q": f"{_site_teil(subs)} {q}"}
    if ZEIT_DDG.get(zeit):
        form["df"] = ZEIT_DDG[zeit]
    schluessel = "ddg:" + json.dumps(form, sort_keys=True)
    treffer = web_cache_hole(schluessel)
    if treffer is not None:
        return treffer
    req = urllib.request.Request(DDG, data=urllib.parse.urlencode(form).encode(), method="POST",
                                 headers={"User-Agent": UA_WEB, "Content-Type": "application/x-www-form-urlencoded"})
    with TAKT_DDG:
        try:
            with urllib.request.urlopen(req, timeout=25) as r:
                code, seite = r.status, r.read().decode("utf-8", "replace")
        except urllib.error.HTTPError as e:
            code, seite = e.code, ""
        except (urllib.error.URLError, TimeoutError) as e:
            raise RuntimeError(f"DuckDuckGo nicht erreichbar ({getattr(e, 'reason', e)})")
    if code != 200 or "anomaly" in seite[:20000].lower():
        pause_setzen("ddg", PAUSE_DDG)
        raise RuntimeError(f"DuckDuckGo sperrt gerade (HTTP {code}), {PAUSE_DDG // 60} min Pause")
    out, gesehen = [], set()
    for m in re.finditer(r'class="result__a"[^>]*href="([^"]+)"[^>]*>(.*?)</a>(.*?)(?=class="result__a"|$)', seite, re.S):
        href = html.unescape(m.group(1))
        if "uddg=" in href:
            href = urllib.parse.parse_qs(urllib.parse.urlparse(href).query).get("uddg", [href])[0]
        t = THREAD_RE.search(href)
        if not t or t.group(2) in gesehen:
            continue
        gesehen.add(t.group(2))
        sn = re.search(r'class="result__snippet"[^>]*>(.*?)</a>', m.group(3), re.S)
        out.append({"id": t.group(2), "sub": t.group(1), "titel": klartext(m.group(2)),
                    "snippet": klartext(sn.group(1)) if sn else "", "quelle": "DuckDuckGo"})
    web_cache_setze(schluessel, out)
    return out


def archiv_suche_sub(q, sub, zeit, anzahl):
    """Archiv-Suche in einem Subreddit: erst Posts, dann Kommentare. Liefert Treffer-Dicts."""
    after = _after(zeit)
    try:
        d = archiv("posts/search", {"subreddit": sub, "query": q, "limit": min(anzahl, 100), "sort": "desc",
                                    "after": after, "fields": POST_FELDER}, suche="posts")
        posts = [post_aus_archiv(p) for p in d.get("data") or []]
        return [{"id": p["id"], "sub": p["sub"], "post": p, "quelle": "Archiv"} for p in posts], None
    except ArchivBremst:
        pass
    d = archiv("comments/search", {"subreddit": sub, "body": q, "limit": 100, "sort": "desc", "after": after,
                                   "fields": "link_id,score,created_utc"}, suche="kommentare")
    zaehler = {}
    for c in d.get("data") or []:
        lid = (c.get("link_id") or "").removeprefix("t3_")
        if lid:
            zaehler[lid] = zaehler.get(lid, 0) + 1
    treffer = [{"id": lid, "sub": sub, "quelle": "Archiv", "erwaehnungen": n}
               for lid, n in sorted(zaehler.items(), key=lambda x: -x[1])]
    return treffer, "Post-Suche des Archivs ruht, gefunden über Kommentare"


# ---------- Ausgabe ----------

def zeile_post(i, p, extra=""):
    teile = [f"r/{p['sub']}", f"/u/{p['autor']}", p["datum"][:10]]
    if p.get("score") is not None:
        teile.append(f"Score {p['score']}")
    if p.get("kommentare") is not None:
        teile.append(f"{p['kommentare']} Kommentare")
    kopf = f"{i}. {p['titel']}  [id {p['id']}]\n   " + " · ".join(teile) + (f" · {extra}" if extra else "") + f"\n   {p['link']}"
    return kopf


def _junger_hinweis(posts):
    grenze = time.time() - 36 * 3600
    if any((p.get("zeit") or 0) > grenze for p in posts):
        return "Bei Posts unter 36 Stunden stehen Score und Kommentarzahl im Archiv noch auf 0 oder 1."
    return ""


# ---------- Werkzeuge ----------

def search_reddit(a):
    q = (a.get("query") or "").strip()
    if not q:
        raise RuntimeError("query fehlt")
    subs = _subs(a.get("subreddits"))
    zeit = a.get("time") or "all"
    anzahl = _int(a.get("limit"), 15, 1, 50)
    quelle = a.get("quelle") or "auto"
    sort = a.get("sort") or "relevance"
    hinweise, treffer = [], []

    def archiv_runde():
        with cf.ThreadPoolExecutor(max_workers=min(3, len(subs))) as ex:
            jobs = {ex.submit(archiv_suche_sub, q, s, zeit, anzahl): s for s in subs}
            for job in cf.as_completed(jobs):
                s = jobs[job]
                try:
                    gef, notiz = job.result()
                    treffer.extend(gef)
                    if notiz:
                        hinweise.append(f"Archiv r/{s}: {notiz}")
                except (ArchivBremst, RuntimeError) as e:
                    hinweise.append(f"Archiv r/{s}: {e}")

    # 1. Bei Subreddit und kurzem Zeitraum erst das kostenlose Archiv, Google nur, wenn das zu wenig bringt
    kurz = zeit in ("hour", "day", "week") or sort == "new"
    archiv_zuerst = quelle == "archiv" or (quelle == "auto" and subs and kurz)
    if quelle == "archiv" and not subs:
        hinweise.append("Archiv: sucht nur innerhalb von Subreddits, bitte subreddits angeben")
    elif archiv_zuerst:
        archiv_runde()
    genug = archiv_zuerst and len({t["id"] for t in treffer}) >= min(5, anzahl)
    if genug and quelle == "auto":
        hinweise.append("Google gespart: das Archiv brachte genug aktuelle Treffer")

    # 2. Google (SerpApi, dann Serper als Reserve), sonst DuckDuckGo
    web_ok = False
    if not genug and quelle in ("auto", "google"):
        try:
            gefunden, dienst, notizen = google_suche(q, subs, zeit, anzahl, bool(a.get("gruendlich")))
            treffer += gefunden
            hinweise += [f"Google: {n}" for n in notizen]
            web_ok = bool(gefunden)
        except RuntimeError as e:
            hinweise.append(f"Google: {e}")
    if not genug and not web_ok and quelle in ("auto", "duckduckgo"):
        try:
            gefunden = ddg_suche(q, subs, zeit)
            treffer += gefunden
            hinweise.append("DuckDuckGo kennt Reddit-Threads nur bis Mitte 2024 (Reddit lässt seitdem nur Google crawlen)")
            web_ok = bool(gefunden)
        except RuntimeError as e:
            hinweise.append(f"DuckDuckGo: {e}")

    # 3. Ohne Websuche-Treffer bleibt das Archiv (aktuell, aber wechselhaft)
    if quelle == "auto" and subs and not archiv_zuerst and not web_ok:
        archiv_runde()

    # 4. Zusammenführen und mit echten Daten aus dem Archiv anreichern
    reihe, gesehen = [], {}
    for t in treffer:
        if t["id"] in gesehen:
            alt = gesehen[t["id"]]
            if t["quelle"] not in alt["quellen"]:
                alt["quellen"].append(t["quelle"])
            alt["erwaehnungen"] = alt.get("erwaehnungen") or t.get("erwaehnungen")
            continue
        t = dict(t, quellen=[t["quelle"]])
        gesehen[t["id"]] = t
        reihe.append(t)
    fehlen = [t["id"] for t in reihe if not t.get("post")]
    daten = {}
    if fehlen:
        try:
            daten = posts_nach_ids(fehlen)
        except RuntimeError as e:
            hinweise.append(f"Archiv (Thread-Daten): {e}")
    posts = []
    for t in reihe:
        p = t.get("post") or daten.get(t["id"])
        if not p:
            p = {"id": t["id"], "sub": t.get("sub", "?"), "titel": t.get("titel") or "?", "autor": "?", "datum": "",
                 "link": f"{BASE}/r/{t.get('sub', '')}/comments/{t['id']}/", "text": "", "zeit": 0}
        p = dict(p, quellen=t["quellen"], snippet=t.get("snippet") or "", erwaehnungen=t.get("erwaehnungen"))
        posts.append(p)
    if sort == "top":
        posts.sort(key=lambda p: p.get("score") or 0, reverse=True)
    elif sort == "comments":
        posts.sort(key=lambda p: p.get("kommentare") or 0, reverse=True)
    elif sort == "new":
        posts.sort(key=lambda p: p.get("zeit") or 0, reverse=True)
    posts = posts[:anzahl]

    ort = f" in r/{'+'.join(subs)}" if subs else ""
    kopf = [f"Reddit-Suche „{q}“{ort}: {len(posts)} Threads"]
    junger = _junger_hinweis(posts)
    if junger:
        hinweise.append(junger)
    if hinweise:
        kopf += ["Hinweise: " + " | ".join(hinweise)]
    if not posts:
        return "\n".join(kopf) + "\n\nKeine Treffer."
    zeilen = []
    for i, p in enumerate(posts, 1):
        extra = "über " + "+".join(p["quellen"])
        if p.get("erwaehnungen"):
            extra += f" ({p['erwaehnungen']} Kommentare erwähnen es)"
        zeilen.append(zeile_post(i, p, extra))
        text = p.get("text") or p.get("snippet") or ""
        if text:
            zeilen.append("   " + _kurz(text, 280).replace("\n", " "))
    return "\n".join(kopf) + "\n\nMit get_threads mehrere Threads auf einmal lesen (IDs oder Links).\n\n" + "\n".join(zeilen)


def _baum(knoten, tiefe, out, mehr):
    for k in knoten or []:
        if not isinstance(k, dict):
            continue
        if k.get("kind") == "more":
            kinder = (k.get("data") or {}).get("children") or k.get("children") or []
            mehr[0] += len(kinder) if isinstance(kinder, list) else 1
            continue
        d = k["data"] if isinstance(k.get("data"), dict) else k
        rep = d.get("replies")
        if isinstance(rep, dict):
            rep = (rep.get("data") or {}).get("children") or []
        kinder = []
        if isinstance(rep, list):
            _baum(rep, tiefe + 1, kinder, mehr)
        if d.get("body") is not None:
            out.append({"d": d, "tiefe": tiefe, "kinder": kinder})
    return out


def _sortiere_baum(knoten, sort):
    if sort == "new":
        schl = lambda n: -(n["d"].get("created_utc") or 0)
    elif sort == "old":
        schl = lambda n: n["d"].get("created_utc") or 0
    else:
        schl = lambda n: -(n["d"].get("score") or 0)
    knoten.sort(key=schl)
    for n in knoten:
        _sortiere_baum(n["kinder"], sort)


def _flach(knoten, out):
    for n in knoten:
        out.append(n)
        _flach(n["kinder"], out)
    return out


def thread_text(pid, limit, sort, text_max=1500):
    posts = posts_nach_ids([pid])
    post = posts.get(pid)
    if not post:
        return f"Thread {pid} nicht im Archiv gefunden (privates oder gesperrtes Subreddit, oder ID falsch)."
    holen = min(max(limit * 2, 100), 1500)   # mehr holen als zeigen, damit die besten dabei sind
    t = archiv("comments/tree", {"link_id": pid, "limit": holen, "start_depth": 12, "start_breadth": holen})
    mehr = [0]
    baum = _baum(t.get("data") or [], 0, [], mehr)
    _sortiere_baum(baum, sort)
    alle = _flach(baum, [])
    gezeigt = alle[:limit]
    kopf = [post["titel"], zeile_post(0, post).split("\n", 1)[1].strip()]
    if post.get("flair"):
        kopf.append(f"   Flair: {post['flair']}")
    if post.get("extern"):
        kopf.append(f"   Verlinkt: {post['extern']}")
    out = kopf + ["", _kurz(post["text"], 6000) or "(kein Text)", ""]
    rest = len(alle) - len(gezeigt) + mehr[0]
    out.append(f"Kommentare: {len(gezeigt)} gezeigt" + (f", {rest} weitere nicht gezeigt" if rest > 0 else "")
               + f", sortiert nach {'Score' if sort == 'top' else sort}, eingerückt nach Antwortebene:")
    for n in gezeigt:
        d = n["d"]
        einzug = "  " * min(n["tiefe"], 8)
        body = klartext(d.get("body") or "")
        if body in ("[deleted]", "[removed]"):
            body = "(gelöscht)"
        op = " (OP)" if d.get("is_submitter") or d.get("author") == post["autor"] else ""
        score = d.get("score")
        text = _kurz(body, text_max).replace("\n", "\n" + einzug + "  ")
        out.append(f"\n{einzug}[{score if score is not None else '?'} · /u/{d.get('author') or '?'}{op} · {_datum(d.get('created_utc'))[:10]}] {text}")
    junger = _junger_hinweis([post])
    if junger:
        out.append("\n" + junger)
    return "\n".join(out)


def _pid_aus(eingabe):
    eingabe = (eingabe or "").strip()
    m = re.search(r"/comments/([a-z0-9]+)", eingabe) or re.search(r"redd\.it/([a-z0-9]+)", eingabe)
    if m:
        return m.group(1)
    eingabe = eingabe.removeprefix("t3_")
    if re.fullmatch(r"[a-z0-9]{4,10}", eingabe):
        return eingabe
    raise RuntimeError(f"Keine Reddit-Post-ID oder kein Post-Link erkannt: {eingabe[:80]}")


def get_post_details(a):
    pid = _pid_aus(a.get("url") or a.get("post_id") or "")
    limit = _int(a.get("comment_limit"), 100, 1, 1000)
    return thread_text(pid, limit, a.get("comment_sort") or "top")


def get_threads(a):
    eintraege = a.get("threads") or []
    if isinstance(eintraege, str):
        eintraege = re.split(r"[\s,]+", eintraege)
    pids = list(dict.fromkeys(_pid_aus(e) for e in eintraege if str(e).strip()))
    if not pids:
        raise RuntimeError("threads fehlt (Liste aus IDs oder Links)")
    pids = pids[:10]
    limit = _int(a.get("comment_limit"), 40, 1, 300)
    sort = a.get("comment_sort") or "top"
    posts_nach_ids(pids)   # alle Köpfe in einem Abruf, landen im Cache
    with cf.ThreadPoolExecutor(max_workers=ARCHIV_GLEICHZEITIG) as ex:
        ergebnisse = list(ex.map(lambda p: _sicher(thread_text, p, limit, sort, 900), pids))
    trenner = "\n\n" + "═" * 60 + "\n\n"
    return f"{len(pids)} Threads aus dem Archiv, je bis {limit} Kommentare\n\n" + trenner.join(ergebnisse)


def _sicher(f, pid, *args):
    try:
        return f(pid, *args)
    except Exception as e:
        return f"Thread {pid}: Fehler: {e}"


def search_comments(a):
    q = (a.get("query") or "").strip()
    subs = _subs(a.get("subreddits"))
    if not q or not subs:
        raise RuntimeError("query und subreddits angeben (das Archiv sucht Kommentare nur innerhalb von Subreddits)")
    zeit = a.get("time") or "all"
    anzahl = _int(a.get("limit"), 30, 1, 100)
    after = _after(zeit)
    kommentare, hinweise = [], []

    def eine(sub):
        d = archiv("comments/search", {"subreddit": sub, "body": q, "limit": anzahl, "sort": "desc", "after": after,
                                       "fields": "id,link_id,author,body,score,created_utc,subreddit"}, suche="kommentare")
        return d.get("data") or []

    with cf.ThreadPoolExecutor(max_workers=min(3, len(subs))) as ex:
        jobs = {ex.submit(eine, s): s for s in subs}
        for job in cf.as_completed(jobs):
            try:
                kommentare += job.result()
            except (ArchivBremst, RuntimeError) as e:
                hinweise.append(f"r/{jobs[job]}: {e}")
    if not kommentare:
        return f"Kommentarsuche „{q}“: keine Treffer." + (" Hinweise: " + " | ".join(hinweise) if hinweise else "")
    titel = {}
    try:
        titel = posts_nach_ids([(c.get("link_id") or "").removeprefix("t3_") for c in kommentare])
    except RuntimeError as e:
        hinweise.append(f"Thread-Titel: {e}")
    if (a.get("sort") or "new") == "top":
        kommentare.sort(key=lambda c: c.get("score") or 0, reverse=True)
    else:
        kommentare.sort(key=lambda c: c.get("created_utc") or 0, reverse=True)
    zeilen = [f"Kommentarsuche „{q}“ in r/{'+'.join(subs)}: {len(kommentare)} Kommentare (Archiv)"]
    if hinweise:
        zeilen.append("Hinweise: " + " | ".join(hinweise))
    for i, c in enumerate(kommentare[:anzahl], 1):
        lid = (c.get("link_id") or "").removeprefix("t3_")
        p = titel.get(lid)
        sub = c.get("subreddit") or (p["sub"] if p else "")
        zeilen.append(f"\n{i}. [{c.get('score')} · /u/{c.get('author')} · {_datum(c.get('created_utc'))[:10]} · r/{sub}] "
                      f"im Thread „{p['titel'] if p else lid}“ [id {lid}]\n   {BASE}/r/{sub}/comments/{lid}/_/{c.get('id')}/\n   "
                      + _kurz(klartext(c.get("body") or ""), 600).replace("\n", "\n   "))
    return "\n".join(zeilen)


def browse_subreddit(a):
    sub = _subs([a.get("subreddit") or ""])
    if not sub:
        raise RuntimeError("subreddit fehlt")
    sub = sub[0]
    sort = a.get("sort") or "hot"
    anzahl = _int(a.get("limit"), 25, 1, 100)
    if sort == "new":
        d = archiv("posts/search", {"subreddit": sub, "limit": anzahl, "sort": "desc", "fields": POST_FELDER})
        posts = [post_aus_archiv(p) for p in d.get("data") or []]
        art = "neueste zuerst"
    else:
        zeit = a.get("time") or ("week" if sort == "top" else None)
        tage = ZEIT_TAGE.get(zeit, 3) if sort == "top" else 3
        after = int(time.time() - tage * 86400)
        # Posts unter 36 h haben im Archiv noch keinen Score: für „hot“ das Fenster davor nehmen
        before = int(time.time() - 36 * 3600) if sort == "hot" else None
        if sort == "hot":
            after = int(time.time() - 5 * 86400)
        # rückwärts blättern, höchstens 8 Seiten à 100 Posts
        roh = []
        for _ in range(8):
            d = archiv("posts/search", {"subreddit": sub, "limit": 100, "sort": "desc", "after": after, "before": before,
                                        "fields": "id,title,subreddit,author,created_utc,score,num_comments,selftext"})
            seite = d.get("data") or []
            roh += seite
            if len(seite) < 100:
                break
            before = int(min(_zahl(p.get("created_utc"), 0) for p in seite))
        posts = [post_aus_archiv(p) for p in roh]
        posts.sort(key=lambda p: p.get("score") or 0, reverse=True)
        posts = posts[:anzahl]
        art = ("beliebteste der letzten 1,5 bis 5 Tage (Ersatz für hot)" if sort == "hot"
               else f"nach Score, Zeitraum {zeit}")
        if len(roh) >= 800 and (min(_zahl(p.get("created_utc"), 0) for p in roh) > after + 86400):
            art += f", nur die neuesten {len(roh)} Posts im Zeitraum gesehen (bis {_datum(min(p['created_utc'] for p in roh))[:10]})"
    zeilen = [f"r/{sub}: {len(posts)} Posts, {art} (Archiv)"]
    junger = _junger_hinweis(posts)
    if junger:
        zeilen.append(junger)
    zeilen.append("")
    for i, p in enumerate(posts, 1):
        zeilen.append(zeile_post(i, p))
        if p["text"]:
            zeilen.append("   " + _kurz(p["text"], 200).replace("\n", " "))
    return "\n".join(zeilen)


def reddit_status(a):
    zeilen = [f"reddit-mcp {VERSION}"]
    key2 = serpapi_key()
    if key2:
        konto = ""
        try:
            req = urllib.request.Request(SERPAPI_KONTO + "?" + urllib.parse.urlencode([("api_key", key2)]))
            with urllib.request.urlopen(req, timeout=20) as r:
                k = json.loads(r.read())
            konto = (f", laut SerpApi diesen Monat {k.get('this_month_usage', '?')} genutzt, "
                     f"{k.get('plan_searches_left', k.get('total_searches_left', '?'))} übrig")
        except Exception as e:
            konto = f", Kontostand nicht abrufbar ({e})"
        zeilen.append(f"Google über SerpApi (zuerst): eingerichtet, hier gezählt "
                      f"{verbraucht('serpapi')} von {SERPAPI_FREI} im Monat{konto}")
    else:
        zeilen.append(f"Google über SerpApi: kein Schlüssel (nach {SERPAPI_KEY_DATEI} legen)")
    key = serper_key()
    if key:
        leer = " · GUTHABEN AUFGEBRAUCHT" if pause_bis(_leer_name("serper", key)) else ""
        zeilen.append(f"Google über Serper (Reserve): eingerichtet, hier gezählt {serper_verbraucht()} von {SERPER_FREI} Gratis-Suchen (einmalig){leer}")
    else:
        zeilen.append(f"Google über Serper: kein Schlüssel (nach {SERPER_KEY_DATEI} legen)")
    try:
        n = len(list((CACHE_DIR / "suche").glob("*.json")))
        zeilen.append(f"Gespeicherte Websuchen (7 Tage, kosten nichts): {n}")
    except OSError:
        pass
    bis = pause_bis("ddg")
    zeilen.append("DuckDuckGo: " + (f"gesperrt bis {_uhr(bis)}" if bis else "frei") + " (Reddit-Index nur bis Mitte 2024)")
    for art, name in (("posts", "Post"), ("kommentare", "Kommentar")):
        bis = pause_bis(f"archiv-{art}")
        zeilen.append(f"Archiv, {name}suche: " + (f"ruht bis {_uhr(bis)}" if bis else "frei"))
    try:
        d = archiv("posts/search", {"subreddit": "AskReddit", "limit": 1, "sort": "desc", "fields": "created_utc"})  # klemmt selten kurz
        neu = (d.get("data") or [{}])[0].get("created_utc")
        alter = (time.time() - float(neu)) / 60 if neu else None
        zeilen.append(f"Archiv Arctic Shift: erreichbar, neuester Post in r/AskReddit vor {alter:.0f} min" if alter is not None
                      else "Archiv Arctic Shift: erreichbar, aber keine Daten")
    except RuntimeError as e:
        zeilen.append(f"Archiv Arctic Shift: {e}")
    return "\n".join(zeilen)


QUELLE = {"type": "string", "enum": ["auto", "google", "duckduckgo", "archiv"], "default": "auto",
          "description": "auto = bei Subreddits und kurzem Zeitraum erst das Archiv, sonst Google (SerpApi, dann Serper), ersatzweise DuckDuckGo"}
SORT_K = {"type": "string", "enum": ["top", "new", "old"], "default": "top"}

WERKZEUGE = {
    "search_reddit": (search_reddit,
        "Reddit-Threads finden (ganz Reddit oder bestimmte Subreddits). Sucht über Google (SerpApi, dann Serper als Reserve), ersatzweise DuckDuckGo, "
        "und innerhalb von Subreddits im Archiv; gleiche Suchen bleiben eine Woche gespeichert. Liefert Titel, Subreddit, Datum, Score, Kommentarzahl, Link und Post-ID.", {
        "query": {"type": "string", "description": "Suchbegriff, am besten englisch"},
        "subreddits": {"type": "array", "items": {"type": "string"}, "description": "Subreddits ohne r/, z. B. [\"Monitors\", \"OLED_Gaming\"]; leer = ganz Reddit"},
        "time": {"type": "string", "enum": ["hour", "day", "week", "month", "year", "all"], "default": "all"},
        "sort": {"type": "string", "enum": ["relevance", "top", "new", "comments"], "default": "relevance"},
        "limit": {"type": "number", "default": 15, "minimum": 1, "maximum": 50},
        "quelle": QUELLE,
        "gruendlich": {"type": "boolean", "default": False,
                       "description": "true = zusätzlich die Serper-Reserve fragen (etwa dreimal so viele Threads, kostet 1 von 2.500 einmaligen). Für wichtige Recherchen."},
    }, ["query"]),
    "get_threads": (get_threads,
        "Mehrere Reddit-Threads auf einmal lesen (bis 10, parallel): Post-Text und die besten Kommentare mit Antwortebenen und Scores.", {
        "threads": {"type": "array", "items": {"type": "string"}, "description": "Post-IDs oder Links, z. B. [\"132k12r\", \"https://www.reddit.com/r/x/comments/1ab6xkn/...\"]"},
        "comment_limit": {"type": "number", "default": 40, "minimum": 1, "maximum": 300, "description": "Kommentare je Thread"},
        "comment_sort": SORT_K,
    }, ["threads"]),
    "get_post_details": (get_post_details,
        "Einen Reddit-Thread ausführlich lesen: Post-Text und bis 1000 Kommentare mit Antwortebenen und Scores. url ODER post_id angeben.", {
        "url": {"type": "string", "description": "Link zum Post"},
        "post_id": {"type": "string", "description": "Post-ID, z. B. 1unfjac"},
        "comment_limit": {"type": "number", "default": 100, "minimum": 1, "maximum": 1000},
        "comment_sort": SORT_K,
    }, []),
    "search_comments": (search_comments,
        "Kommentare in Subreddits nach Begriffen durchsuchen (Archiv): was Leute zu einem Produkt oder Thema sagen, mit Link zum Kommentar. "
        "Klappt in mittelgroßen Subreddits, in sehr großen (z. B. buildapc) oft nicht.", {
        "query": {"type": "string", "description": "Begriffe; \"genaue Phrase\", A OR B, -ohne"},
        "subreddits": {"type": "array", "items": {"type": "string"}, "description": "Pflicht, ohne r/"},
        "time": {"type": "string", "enum": ["day", "week", "month", "year", "all"], "default": "all"},
        "sort": {"type": "string", "enum": ["new", "top"], "default": "new"},
        "limit": {"type": "number", "default": 30, "minimum": 1, "maximum": 100},
    }, ["query", "subreddits"]),
    "browse_subreddit": (browse_subreddit,
        "Posts eines Subreddits auflisten: hot (beliebt der letzten Tage), new oder top in einem Zeitraum.", {
        "subreddit": {"type": "string", "description": "Subreddit ohne r/"},
        "sort": {"type": "string", "enum": ["hot", "new", "top"], "default": "hot"},
        "time": {"type": "string", "enum": ["day", "week", "month", "year"], "default": "week"},
        "limit": {"type": "number", "default": 25, "minimum": 1, "maximum": 100},
    }, ["subreddit"]),
    "reddit_status": (reddit_status, "Zeigt, welche Quellen gerade gehen (Google/Serper mit Verbrauch, DuckDuckGo, Archiv und wie aktuell es ist).", {}, []),
}

ANLEITUNG = (
    "Reddit lesen ohne Reddit-API (RSS ist seit 13.11.2026 abgeschaltet). Typisch: search_reddit (mit subreddits, "
    "wenn bekannt), dann get_threads mit den 3 bis 8 besten IDs auf einmal. Threads kommen aus dem Archiv Arctic Shift: "
    "fast live, mit Antwortebenen und Scores (bei Posts unter 36 h noch 0 oder 1). Threads lesen ist schnell und darf "
    "parallel laufen. Suchen sparsamer: Google kostet Kontingent (SerpApi 250 im Monat, Serper 2.500 einmalig als Reserve), DuckDuckGo und die Archiv-Suche drosseln "
    "bei vielen Abfragen. Für Meinungen zu einem Produkt auch search_comments in passenden Subreddits."
)


def antwort(mid, result=None, error=None):
    msg = {"jsonrpc": "2.0", "id": mid}
    if error is not None:
        msg["error"] = error
    else:
        msg["result"] = result
    with _ausgabe_lock:
        sys.stdout.write(json.dumps(msg, ensure_ascii=False) + "\n")
        sys.stdout.flush()


def werkzeug_ausfuehren(mid, name, argumente):
    try:
        text = WERKZEUGE[name][0](argumente or {})
        antwort(mid, {"content": [{"type": "text", "text": text}]})
    except Exception as e:
        log(f"{name}: {e}")
        antwort(mid, {"content": [{"type": "text", "text": f"Fehler: {e}"}], "isError": True})


def bearbeite(msg):
    methode, mid, params = msg.get("method"), msg.get("id"), msg.get("params") or {}
    if methode == "initialize":
        antwort(mid, {
            "protocolVersion": params.get("protocolVersion") or "2025-06-18",
            "capabilities": {"tools": {}},
            "serverInfo": {"name": "reddit-mcp", "version": VERSION},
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
        threading.Thread(target=werkzeug_ausfuehren, args=(mid, name, params.get("arguments")), daemon=True).start()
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
    # stdin zu: laufende Werkzeuge noch fertig werden lassen
    for t in threading.enumerate():
        if t is not threading.current_thread() and t.daemon:
            t.join(timeout=120)


if __name__ == "__main__":
    main()
