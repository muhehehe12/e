"""
scraper_sbazar.py — Sbazar.cz Lead Scraper (CZ)
================================================
A doua sursa pentru piata cehe, complementar la bazos.cz.
Sbazar.cz e detinut de Seznam.cz (echivalent Google-ul CZ),
cu ~1.8M anunturi. Categorii relevante pentru noi:
  - /82-sluzby/{oras}        (Servicii generale)
  - /123-remeslnici/{oras}   (Mestesugari)

URL-uri CONFIRMATE prin cautare live:
  /82-sluzby/praha?noredirect=1
  /123-remeslnici/brno?kde=m5740
  /123-remeslnici/brno-mesto/cena-do-10000-kc/nejlevnejsi
  /hledej/{termen}/123-remeslnici/{oras}/  (cautare cu filtru)

ATENTIE: am vazut deja un mesaj de blocare anti-bot pe sbazar
(prin VPN/proxy avertisment). Risc real — folosim circuit
breaker + backoff exponential.
"""
from __future__ import annotations

import asyncio
import logging
import re
import sys
from dataclasses import dataclass

import httpx
from bs4 import BeautifulSoup, Tag
from sqlalchemy import select

from database import AsyncSessionLocal, Job, JobStatus, init_db
from http_resilience import CircuitBreaker, fetch_with_retry

logger = logging.getLogger(__name__)

_SBAZAR_BASE = "https://www.sbazar.cz"

# Pattern URL anunt — sbazar foloseste slug-id format scurt
# Exemple comune: /lq3vk, /mba5 etc — 5+ caractere alfanumerice
# Anunturile sunt linkate ca <a href="/SLUG"> in pagina de listing
_LISTING_RE = re.compile(r"^/[a-z0-9]{5,15}$")

_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/124.0.0.0 Safari/537.36"
    ),
    "Accept-Language": "cs-CZ,cs;q=0.9",
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Connection": "keep-alive",
}

# Telefoane CZ (acelasi format ca bazos)
_PHONE_RE = re.compile(
    r"(?:\+?420[\s\-]?)?"
    r"(?:0)?"
    r"(?:[2-7]\d{2})"
    r"[\s\-]?\d{3}"
    r"[\s\-]?\d{3}"
)


def _norm(raw: str) -> str:
    d = re.sub(r"[^\d]", "", raw).lstrip("0")
    if not d.startswith("420"):
        d = "420" + d
    return "+" + d


def _valid(phone: str) -> bool:
    d = re.sub(r"[^\d]", "", phone)
    return len(d) == 12 and d.startswith("420")


def _find_phone(text: str) -> str | None:
    for m in _PHONE_RE.finditer(text):
        p = _norm(m.group(0))
        if _valid(p):
            return p
    return None


@dataclass
class Lead:
    business_name: str
    phone_number: str
    niche: str
    url: str
    description: str = ""


# ================================================================
# Toate 14 kraje CZ (centre principale) — slug oras pentru sbazar
# Slug-uri NEVERIFICATE individual (lowercase, fara diacritice),
# urmeaza conventia vazuta in URL-urile reale (praha, brno-mesto).
# ================================================================

_CITIES_SBAZAR: dict[str, str] = {
    "Praha":              "praha",
    "Brno":               "brno-mesto",
    "Ostrava":            "ostrava-mesto",
    "Plzen":              "plzen-mesto",
    "Liberec":            "liberec",
    "Olomouc":            "olomouc",
    "Usti nad Labem":     "usti-nad-labem-mesto",
    "Hradec Kralove":     "hradec-kralove",
    "Ceske Budejovice":   "ceske-budejovice",
    "Pardubice":          "pardubice",
    "Zlin":               "zlin",
    "Jihlava":            "jihlava",
    "Karlovy Vary":       "karlovy-vary",
    "Kladno":             "kladno",
}


# ================================================================
# Nise — termeni de cautare in cehe pentru sbazar /hledej/
# ================================================================

_NICHES_SBAZAR: list[tuple[str, list[str]]] = [
    ("Maliri a natiraci",   ["malir", "natirac"]),
    ("Instalaterske prace", ["instalater", "topenar"]),
    ("Elektrikari",         ["elektrikar", "elektroinstalace"]),
    ("Stavebni prace",      ["zedník", "stavebni", "rekonstrukce"]),
    ("Uklidove sluzby",     ["uklid", "cisteni"]),
    ("Zahradnicke prace",   ["zahradnik", "sekani travy"]),
    ("Stehovani",           ["stehovani"]),
    ("Pokrivaci",           ["pokryvac", "strecha"]),
]


def _slug(term: str) -> str:
    s = term.strip().lower()
    s = re.sub(r"[^\w\s\-]", "", s)
    s = re.sub(r"\s+", "-", s)
    return s


# ================================================================
# Parse pagina cu listari -> URL-uri anunt
# ================================================================

def _get_listing_urls(html: str) -> list[str]:
    soup = BeautifulSoup(html, "lxml")
    results: list[str] = []
    seen: set[str] = set()

    for a in soup.find_all("a", href=True):
        if not isinstance(a, Tag):
            continue
        href = str(a.get("href", "")).split("?")[0].split("#")[0]

        if not _LISTING_RE.match(href):
            continue

        url = _SBAZAR_BASE + href
        if url not in seen:
            seen.add(url)
            results.append(url)

    return results


# ================================================================
# Parse pagina detaliu anunt
# ================================================================

def _parse_detail(html: str) -> tuple[str, str | None, str]:
    """Returneaza (title, phone_or_None, description)."""
    soup = BeautifulSoup(html, "lxml")

    title = "Neznamy podnikatel"
    h1 = soup.find("h1")
    if h1 and isinstance(h1, Tag):
        t = h1.get_text(strip=True)
        if t and len(t) > 3:
            title = t

    # Telefon — tel: link sau scan text
    phone: str | None = None
    for a in soup.find_all("a", href=True):
        href = str(a.get("href", ""))
        if href.startswith("tel:"):
            p = _find_phone(href.replace("tel:", ""))
            if p:
                phone = p
                break

    if not phone:
        phone = _find_phone(soup.get_text(" ", strip=True))

    # Descriere — paragraful principal sau text complet trunchiat
    description = ""
    for cls_kw in ["description", "popis", "inzerat-popis", "ad-text"]:
        el = soup.find(attrs={"class": lambda c: c and any(
            cls_kw in cl.lower() for cl in c)})
        if el and isinstance(el, Tag):
            t = el.get_text(" ", strip=True)
            if t and len(t) > 20:
                description = t
                break

    if not description:
        description = soup.get_text(" ", strip=True)[:1500]

    return title, phone, description.strip()[:1500]


# ================================================================
# Scrape o nisa pe toate orasele
# ================================================================

async def _scrape_niche_sbazar(
    client: httpx.AsyncClient,
    niche: str,
    terms: list[str],
    seen_phones: set[str],
    breaker: CircuitBreaker,
) -> list[Lead]:
    leads: list[Lead] = []

    for city_name, city_slug in _CITIES_SBAZAR.items():
        if breaker.is_open():
            logger.warning(
                "[Sbazar:%s] circuit deschis — sar peste oras='%s'",
                niche, city_name,
            )
            break

        for term in terms:
            term_slug = _slug(term)
            # /hledej/{termen}/123-remeslnici/{oras}/
            url = f"{_SBAZAR_BASE}/hledej/{term_slug}/123-remeslnici/{city_slug}/"

            r = await fetch_with_retry(
                client, url, headers=_HEADERS,
                breaker=breaker, max_retries=3,
            )
            if r is None:
                continue

            listing_urls = _get_listing_urls(r.text)
            if not listing_urls:
                await asyncio.sleep(1.5)
                continue

            logger.info(
                "[Sbazar:%s] oras='%s' term='%s' -> %d URL-uri",
                niche, city_name, term, len(listing_urls),
            )

            for listing_url in listing_urls:
                dr = await fetch_with_retry(
                    client, listing_url, headers=_HEADERS,
                    breaker=breaker, max_retries=2,
                )
                if dr is None:
                    continue

                title, phone, description = _parse_detail(dr.text)

                if not phone or phone in seen_phones:
                    continue

                seen_phones.add(phone)
                leads.append(Lead(
                    business_name=title,
                    phone_number=phone,
                    niche=niche,
                    url=listing_url,
                    description=description,
                ))
                logger.info(
                    "LEAD_SBAZAR [%s] oras='%s': '%s' -> %s",
                    niche[:20], city_name, title[:40], phone,
                )
                await asyncio.sleep(1.5)

            await asyncio.sleep(2.0)

    return leads


# ================================================================
# Insert in DB
# ================================================================

async def _insert(leads: list[Lead]) -> int:
    n = 0
    async with AsyncSessionLocal() as session:
        for lead in leads:
            exists = await session.scalar(
                select(Job).where(Job.phone_number == lead.phone_number)
            )
            if exists:
                continue
            session.add(Job(
                business_name=lead.business_name,
                phone_number=lead.phone_number,
                niche=lead.niche,
                description=lead.description,
                language="Czech",
                status=JobStatus.SCRAPED,
            ))
            n += 1
        await session.commit()
    return n


# ================================================================
# Main
# ================================================================

async def run_scraper_sbazar(total: int = 200) -> None:
    await init_db()
    logger.info("Sbazar scraper: %d nise x %d orase",
                len(_NICHES_SBAZAR), len(_CITIES_SBAZAR))

    grand = 0
    seen_phones: set[str] = set()
    breaker = CircuitBreaker("sbazar.cz", threshold=5, cooldown_sec=300)

    async with httpx.AsyncClient(
        http2=False, follow_redirects=True, timeout=30.0,
    ) as client:
        for niche, terms in _NICHES_SBAZAR:
            logger.info("=== SBAZAR: %s ===", niche)
            leads = await _scrape_niche_sbazar(
                client, niche, terms, seen_phones, breaker,
            )

            # De-dup local pe telefon
            local_seen: set[str] = set()
            unique = [l for l in leads
                      if not (l.phone_number in local_seen
                              or local_seen.add(l.phone_number))]  # type: ignore

            inserted = await _insert(unique)
            grand += inserted
            logger.info("SBAZAR %s: gasit=%d inserat=%d",
                        niche, len(unique), inserted)

            if breaker.is_open():
                logger.warning(
                    "Sbazar: circuit deschis dupa %s, opresc devreme", niche,
                )
                break

            await asyncio.sleep(4.0)

    logger.info("DONE SBAZAR. Total lead-uri noi: %d", grand)


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
        stream=sys.stdout,
    )
    asyncio.run(run_scraper_sbazar(total=200))
