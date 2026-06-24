"""
scraper_okazii.py — Okazii.ro Lead Scraper (RO)
=================================================
A treia sursa pentru piata RO, complementar la OLX si Publi24.
Okazii.ro e PREDOMINANT marketplace de produse (6M produse), DAR
are categoria "Servicii" cu anunturi de meseriasi.

NOTA realista: volumul de meseriasi pe Okazii e mai mic decat
pe OLX/Publi24. E sursa secundara, dar adaugarea ei creste
acoperirea totala fara risc tehnic mare.

URL-uri confirmate prin cautare:
  https://www.okazii.ro/catalog/         (toate categoriile)
  In categoria Servicii, datele de contact apar direct in anunt
  (telefon + email vizibile).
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

_OKAZII_BASE = "https://www.okazii.ro"

_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/124.0.0.0 Safari/537.36"
    ),
    "Accept-Language": "ro-RO,ro;q=0.9",
    "Accept": "text/html,application/xhtml+xml;q=0.9,*/*;q=0.8",
    "Connection": "keep-alive",
}

# Telefon RO (acelasi format ca OLX/Publi24)
_PHONE_RE = re.compile(
    r"(?:\+?40[\s\-\.]?)?"
    r"(?:0)?"
    r"7\d{2}"
    r"[\s\-\.]?\d{3}"
    r"[\s\-\.]?\d{3}"
)


def _find_phone_ro(text: str) -> str | None:
    for m in _PHONE_RE.finditer(text):
        raw = m.group(0)
        d = re.sub(r"[^\d]", "", raw).lstrip("0")
        if not d.startswith("40"):
            d = "40" + d
        if len(d) == 11 and d.startswith("407"):
            return "+" + d
    return None


@dataclass
class Lead:
    business_name: str
    phone_number: str
    niche: str
    url: str
    description: str = ""


# ================================================================
# Termeni de cautare in categoria Servicii Okazii.ro
# Cautarea generala: /search/{termen}
# ================================================================

_NICHES_OKAZII: list[tuple[str, list[str]]] = [
    ("Constructii si renovari",  ["constructii", "renovari", "amenajari"]),
    ("Instalatii sanitare",      ["instalator", "instalatii sanitare"]),
    ("Electrician",              ["electrician", "instalatii electrice"]),
    ("Zugravit si vopsit",       ["zugrav", "vopsitorie"]),
    ("Curatenie",                ["curatenie", "menaj"]),
    ("Transport si mutari",      ["mutari", "transport marfa"]),
    ("Tamplarie",                ["tamplar", "tamplarie"]),
    ("Faianta gresie",           ["faiantar", "montaj faianta"]),
]


# ================================================================
# Parse: extrage URL-urile de anunturi din lista de cautare
# ================================================================

def _get_listing_urls(html: str) -> list[str]:
    """Extrage URL-urile catre paginile de detaliu ale anunturilor.
    Okazii.ro foloseste pattern /a-XXX-X-... pentru anunturi.
    NOTA: structura HTML poate varia — folosim regex larg, plus
    BeautifulSoup pentru link-uri."""
    soup = BeautifulSoup(html, "lxml")
    results: list[str] = []
    seen: set[str] = set()

    # Pattern URL anunt Okazii: contine -a- in cale + numar id
    listing_re = re.compile(r"^/.*-a-\d+", re.IGNORECASE)

    for a in soup.find_all("a", href=True):
        if not isinstance(a, Tag):
            continue
        href = str(a.get("href", "")).split("?")[0].split("#")[0]
        if not href.startswith("/"):
            continue
        if not listing_re.match(href):
            continue
        url = _OKAZII_BASE + href
        if url in seen:
            continue
        seen.add(url)
        results.append(url)

    return results[:30]  # max 30 URL-uri per cautare


# ================================================================
# Parse: extrage titlu + telefon + descriere din pagina detaliu
# ================================================================

def _parse_detail(html: str) -> tuple[str, str | None, str]:
    """Returneaza (title, phone_or_None, description).
    Confirmat: in categoria Servicii datele de contact apar in anunt."""
    soup = BeautifulSoup(html, "lxml")

    # Titlu
    title = "Prestator servicii"
    h1 = soup.find("h1")
    if h1 and isinstance(h1, Tag):
        t = h1.get_text(strip=True)
        if t and len(t) > 3:
            title = t

    if title == "Prestator servicii":
        og = soup.find("meta", {"property": "og:title"})
        if og and isinstance(og, Tag):
            c = og.get("content", "")
            if c:
                title = str(c).strip()

    # Telefon — tel: link sau scan text
    phone: str | None = None
    for a in soup.find_all("a", href=True):
        href = str(a.get("href", ""))
        if href.startswith("tel:"):
            p = _find_phone_ro(href.replace("tel:", ""))
            if p:
                phone = p
                break

    if not phone:
        # Cauta in textul complet — pe Okazii telefonul e vizibil direct
        phone = _find_phone_ro(soup.get_text(" ", strip=True))

    # Descriere
    description = ""
    for cls_kw in ["description", "descriere", "ad-description", "product-description"]:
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
# Scrape o nisa
# ================================================================

async def _scrape_niche_okazii(
    client: httpx.AsyncClient,
    niche: str,
    terms: list[str],
    target: int,
    seen_phones: set[str],
    breaker: CircuitBreaker,
) -> list[Lead]:
    leads: list[Lead] = []

    for term in terms:
        if breaker.is_open():
            logger.warning("[Okazii:%s] circuit deschis", niche)
            break

        # Cautare generala: /search/{termen}
        search_url = f"{_OKAZII_BASE}/search/{term.replace(' ', '+')}"

        r = await fetch_with_retry(
            client, search_url, headers=_HEADERS, breaker=breaker,
            max_retries=3,
        )
        if r is None:
            continue

        listing_urls = _get_listing_urls(r.text)
        if not listing_urls:
            logger.info("[Okazii:%s] term='%s' -> 0 URL-uri (poate e gol)",
                        niche, term)
            await asyncio.sleep(2.0)
            continue

        logger.info("[Okazii:%s] term='%s' -> %d URL-uri de verificat",
                    niche, term, len(listing_urls))

        for listing_url in listing_urls:
            if len(leads) >= target:
                break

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
            logger.info("LEAD_OKAZII [%s]: '%s' -> %s",
                        niche[:20], title[:40], phone)

            await asyncio.sleep(1.5)

        await asyncio.sleep(2.0)

    return leads[:target]


# ================================================================
# Insert in DB
# ================================================================

async def _insert_okazii(leads: list[Lead]) -> int:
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
                language="Romanian",
                status=JobStatus.SCRAPED,
            ))
            n += 1
        await session.commit()
    return n


# ================================================================
# Main
# ================================================================

async def run_scraper_okazii(total: int = 200) -> None:
    await init_db()
    per_niche = max(5, total // len(_NICHES_OKAZII))
    logger.info("Okazii scraper: %d nise x %d = %d target",
                len(_NICHES_OKAZII), per_niche, total)

    grand = 0
    seen_phones: set[str] = set()
    breaker = CircuitBreaker("okazii.ro", threshold=5, cooldown_sec=300)

    async with httpx.AsyncClient(
        http2=False, follow_redirects=True, timeout=30.0,
    ) as client:
        for niche, terms in _NICHES_OKAZII:
            logger.info("=== OKAZII: %s ===", niche)
            leads = await _scrape_niche_okazii(
                client, niche, terms, per_niche, seen_phones, breaker,
            )

            local_seen: set[str] = set()
            unique = [l for l in leads
                      if not (l.phone_number in local_seen
                              or local_seen.add(l.phone_number))]  # type: ignore

            inserted = await _insert_okazii(unique)
            grand += inserted
            logger.info("OKAZII %s: gasit=%d inserat=%d",
                        niche, len(unique), inserted)

            if breaker.is_open():
                logger.warning("Okazii: circuit deschis, opresc devreme")
                break

            await asyncio.sleep(4.0)

    logger.info("DONE OKAZII. Total lead-uri noi: %d", grand)


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
        stream=sys.stdout,
    )
    asyncio.run(run_scraper_okazii(total=200))
