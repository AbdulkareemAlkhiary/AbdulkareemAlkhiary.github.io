#!/usr/bin/env python3
"""Sahseh.co coupon scraper using Playwright network interception."""

from __future__ import annotations

import argparse
import asyncio
import csv
import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import TYPE_CHECKING, Any
from urllib.parse import urlencode, urlparse
from urllib.robotparser import RobotFileParser

if TYPE_CHECKING:
    import httpx
    from playwright.async_api import BrowserContext, Page, Response

BASE_URL = "https://www.sahseh.co"
OUTPUT_FIELDS = [
    "coupon_id",
    "coupon_code",
    "description",
    "image_url",
    "image_path",
    "store_name",
    "store_slug",
    "discount_text",
    "verified_badge",
    "last_used_text",
    "page_url",
    "scraped_at",
]
BLOCKED_STORES = {
    "ar-travel-mate",
    "en-travel-mate",
    "ar-sais-and-mas",
    "en-sais-and-mas",
}


class ScraperError(RuntimeError):
    """Raised when scraping should abort."""


async_playwright = None
httpx = None


def ensure_dependencies() -> None:
    global async_playwright, httpx
    if async_playwright is not None and httpx is not None:
        return
    try:
        import httpx as _httpx
        from playwright.async_api import async_playwright as _async_playwright
    except ModuleNotFoundError as exc:
        raise ScraperError(
            "Missing dependencies. Install with: pip install httpx playwright"
        ) from exc

    httpx = _httpx
    async_playwright = _async_playwright


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Scrape Sahseh coupons with Playwright")
    parser.add_argument("--output-dir", default=".", help="Directory to write data files")
    parser.add_argument("--delay", type=float, default=2.0, help="Delay between store pages in seconds")
    parser.add_argument("--max-stores", type=int, default=None, help="Limit number of stores to scrape")
    parser.add_argument("--download-images", action="store_true", help="Download store images")
    parser.add_argument("--headful", action="store_true", help="Run browser in headed mode")
    parser.add_argument("--timeout-ms", type=int, default=30000, help="Playwright timeout in ms")
    return parser.parse_args()


async def load_robots() -> RobotFileParser:
    robots_url = f"{BASE_URL}/robots.txt"
    async with httpx.AsyncClient(timeout=20.0, follow_redirects=True) as client:
        response = await client.get(robots_url)
        response.raise_for_status()

    parser = RobotFileParser()
    parser.set_url(robots_url)
    parser.parse(response.text.splitlines())
    return parser


def ensure_allowed(parser: RobotFileParser, user_agent: str = "*") -> None:
    required_paths = ["/stores", "/stores/_payload.json"]
    blocked = [path for path in required_paths if not parser.can_fetch(user_agent, f"{BASE_URL}{path}")]
    if blocked:
        raise ScraperError(f"robots.txt disallows required paths: {', '.join(blocked)}")


async def fetch_store_payload_count(client: httpx.AsyncClient) -> int | None:
    payload_url = f"{BASE_URL}/stores/_payload.json"
    try:
        response = await client.get(payload_url, timeout=20.0)
        response.raise_for_status()
        payload = response.json()
    except Exception:
        return None

    # Nuxt payload structure is nested; we only scan for an integer likely representing total stores.
    stack = [payload]
    seen = set()
    candidates: list[int] = []
    while stack:
        item = stack.pop()
        ident = id(item)
        if ident in seen:
            continue
        seen.add(ident)

        if isinstance(item, dict):
            for key, value in item.items():
                key_lower = str(key).lower()
                if isinstance(value, int) and "total" in key_lower and 1000 <= value <= 10000:
                    candidates.append(value)
                stack.append(value)
        elif isinstance(item, list):
            stack.extend(item)

    return max(candidates) if candidates else None


def parse_discount(coupon: dict[str, Any]) -> str:
    value = coupon.get("discount_value")
    discount_type = (coupon.get("discount_type_slug") or "").lower()
    currency = coupon.get("currency") or coupon.get("currency_code") or ""
    if value in (None, ""):
        return ""

    if "percent" in discount_type:
        return f"{value}% off"

    if currency:
        return f"{value} {currency} off"
    return f"{value} off"


def derive_last_used_text(coupon: dict[str, Any]) -> str:
    usage = coupon.get("coupon_usage_count")
    if isinstance(usage, int):
        return f"Used {usage} times"

    last_usage = coupon.get("last_usage") or coupon.get("approved_at")
    if isinstance(last_usage, str) and last_usage:
        return f"Last activity at {last_usage}"
    return ""


def pick_image_url(store: dict[str, Any]) -> str:
    media = store.get("media") or []
    preferred = {"logo": None, "app_cover": None}
    for item in media:
        if not isinstance(item, dict):
            continue
        collection = item.get("collection_name")
        url = item.get("url")
        if collection in preferred and url:
            preferred[collection] = url
    return preferred["logo"] or preferred["app_cover"] or ""


def normalize_store_slug(raw_slug: str) -> str:
    slug = (raw_slug or "").strip()
    if not slug:
        return slug
    if slug.startswith("ar-") or slug.startswith("en-"):
        return slug
    return f"ar-{slug}"


def build_store_url(slug: str, store_id: Any) -> str:
    query = urlencode({"id": store_id}) if store_id is not None else ""
    if query:
        return f"{BASE_URL}/stores/{slug}?{query}"
    return f"{BASE_URL}/stores/{slug}"


async def discover_stores(context, max_stores: int | None, timeout_ms: int) -> list[dict[str, Any]]:
    stores: dict[str, dict[str, Any]] = {}
    page = await context.new_page()
    page.set_default_timeout(timeout_ms)

    async def capture_store_response(response) -> None:
        if "/api/v1/stores" not in response.url:
            return
        if response.request.resource_type not in {"fetch", "xhr"}:
            return
        try:
            data = await response.json()
        except Exception:
            return

        items = data.get("data") if isinstance(data, dict) else None
        if not isinstance(items, list):
            return

        for item in items:
            if not isinstance(item, dict):
                continue
            raw_slug = item.get("slug")
            store_id = item.get("id")
            slug = normalize_store_slug(str(raw_slug or ""))
            if not slug or slug in BLOCKED_STORES:
                continue
            stores[slug] = {
                "slug": slug,
                "id": store_id,
                "name": item.get("name") or "",
                "url": build_store_url(slug, store_id),
            }

    page.on("response", capture_store_response)

    current_page = 1
    max_pages = 1
    while current_page <= max_pages:
        url = f"{BASE_URL}/stores?page={current_page}"
        await page.goto(url, wait_until="networkidle")
        await asyncio.sleep(1.0)

        # If possible, read pagination metadata from the latest API response.
        try:
            response = await page.wait_for_response(lambda r: "/api/v1/stores" in r.url, timeout=4000)
            payload = await response.json()
            meta = payload.get("meta") if isinstance(payload, dict) else {}
            last_page = meta.get("last_page") if isinstance(meta, dict) else None
            if isinstance(last_page, int) and last_page > max_pages:
                max_pages = last_page
        except Exception:
            # Keep current max_pages when metadata isn't available.
            pass

        if max_stores and len(stores) >= max_stores:
            break
        current_page += 1

    await page.close()
    discovered = list(stores.values())
    if max_stores:
        return discovered[:max_stores]
    return discovered


def extract_coupon_record(coupon: dict[str, Any], store_url: str) -> dict[str, Any]:
    store = coupon.get("store") if isinstance(coupon.get("store"), dict) else {}
    store_slug = normalize_store_slug(str(store.get("slug") or ""))
    now = datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")

    verified = bool(coupon.get("is_verified") or coupon.get("is_exclusive"))
    record = {
        "coupon_id": coupon.get("id"),
        "coupon_code": coupon.get("code") or "",
        "description": coupon.get("description") or coupon.get("name") or "",
        "image_url": pick_image_url(store),
        "image_path": "",
        "store_name": store.get("name") or "",
        "store_slug": store_slug,
        "discount_text": parse_discount(coupon),
        "verified_badge": verified,
        "last_used_text": derive_last_used_text(coupon),
        "page_url": store_url,
        "scraped_at": now,
    }
    return record


async def scrape_store_coupons(page, store_url: str, timeout_ms: int) -> list[dict[str, Any]]:
    page.set_default_timeout(timeout_ms)
    coupons: list[dict[str, Any]] = []
    intercepted_payloads: list[dict[str, Any]] = []

    async def capture_coupon_response(response) -> None:
        url = response.url
        if "/api/v1/" not in url or "coupon" not in url:
            return
        if response.request.resource_type not in {"fetch", "xhr"}:
            return
        try:
            data = await response.json()
        except Exception:
            return
        if isinstance(data, dict) and isinstance(data.get("data"), list):
            intercepted_payloads.append(data)

    page.on("response", capture_coupon_response)
    await page.goto(store_url, wait_until="networkidle")
    await asyncio.sleep(1.0)

    # Attempt pagination clicks while they continue producing coupon payloads.
    for _ in range(20):
        next_button = page.locator(
            "button[aria-label*='next' i], button[rel='next'], .pagination button:last-child"
        )
        if await next_button.count() == 0:
            break
        button = next_button.first
        if not await button.is_enabled():
            break
        before = len(intercepted_payloads)
        try:
            await button.click(timeout=3000)
        except Exception:
            break
        await asyncio.sleep(1.0)
        if len(intercepted_payloads) == before:
            break

    # Parse intercepted payloads first.
    for payload in intercepted_payloads:
        for coupon in payload.get("data", []):
            if isinstance(coupon, dict):
                coupons.append(extract_coupon_record(coupon, store_url))

    # DOM fallback when interception misses.
    if not coupons:
        cards = page.locator("[class*='coupon']")
        count = await cards.count()
        for idx in range(count):
            card = cards.nth(idx)
            desc = (await card.inner_text()).strip()
            image = card.locator("img").first
            image_url = await image.get_attribute("src") if await image.count() else ""
            coupons.append(
                {
                    "coupon_id": "",
                    "coupon_code": "",
                    "description": desc,
                    "image_url": image_url or "",
                    "image_path": "",
                    "store_name": "",
                    "store_slug": "",
                    "discount_text": "",
                    "verified_badge": False,
                    "last_used_text": "",
                    "page_url": store_url,
                    "scraped_at": datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z"),
                }
            )

    page.remove_listener("response", capture_coupon_response)
    return coupons


def deduplicate(records: list[dict[str, Any]]) -> list[dict[str, Any]]:
    seen: set[tuple[Any, str, str]] = set()
    deduped: list[dict[str, Any]] = []
    for record in records:
        key = (
            record.get("coupon_id"),
            record.get("store_slug") or "",
            record.get("coupon_code") or "",
        )
        if key in seen:
            continue
        seen.add(key)
        deduped.append(record)
    return deduped


async def download_images(records: list[dict[str, Any]], images_dir: Path) -> None:
    images_dir.mkdir(parents=True, exist_ok=True)

    async def save_image(client: httpx.AsyncClient, record: dict[str, Any]) -> None:
        image_url = record.get("image_url")
        if not image_url:
            return
        slug = record.get("store_slug") or "store"
        parsed = urlparse(image_url)
        ext = Path(parsed.path).suffix or ".jpg"
        digest = hashlib.sha1(image_url.encode("utf-8")).hexdigest()[:12]
        filename = f"{slug}_{digest}{ext}"
        target = images_dir / filename
        if not target.exists():
            try:
                response = await client.get(image_url, timeout=30.0)
                response.raise_for_status()
                target.write_bytes(response.content)
            except Exception:
                return
        record["image_path"] = str(target)

    async with httpx.AsyncClient(follow_redirects=True) as client:
        await asyncio.gather(*(save_image(client, record) for record in records))


def write_outputs(records: list[dict[str, Any]], output_dir: Path) -> None:
    output_dir.mkdir(parents=True, exist_ok=True)
    jsonl_path = output_dir / "data.jsonl"
    csv_path = output_dir / "data.csv"

    with jsonl_path.open("w", encoding="utf-8") as fp:
        for record in records:
            fp.write(json.dumps(record, ensure_ascii=False) + "\n")

    with csv_path.open("w", encoding="utf-8-sig", newline="") as fp:
        writer = csv.DictWriter(fp, fieldnames=OUTPUT_FIELDS)
        writer.writeheader()
        for record in records:
            writer.writerow({field: record.get(field, "") for field in OUTPUT_FIELDS})


async def run() -> None:
    args = parse_args()
    output_dir = Path(args.output_dir)

    ensure_dependencies()

    robots = await load_robots()
    ensure_allowed(robots)

    async with httpx.AsyncClient(follow_redirects=True) as client:
        store_total_hint = await fetch_store_payload_count(client)

    async with async_playwright() as playwright:
        browser = await playwright.chromium.launch(headless=not args.headful)
        context = await browser.new_context(locale="ar-SA")

        stores = await discover_stores(context, args.max_stores, args.timeout_ms)
        if not stores:
            raise ScraperError("No stores discovered from /stores pages")

        print(f"Discovered {len(stores)} stores", end="")
        if store_total_hint:
            print(f" (payload hint total: {store_total_hint})")
        else:
            print()

        all_records: list[dict[str, Any]] = []
        page = await context.new_page()
        for idx, store in enumerate(stores, start=1):
            store_url = store["url"]
            print(f"[{idx}/{len(stores)}] {store_url}")
            try:
                records = await scrape_store_coupons(page, store_url, args.timeout_ms)
            except Exception as exc:
                print(f"  ! failed: {exc}")
                records = []

            if records:
                print(f"  -> {len(records)} coupons")
            all_records.extend(records)
            await asyncio.sleep(max(args.delay, 0.0))

        await page.close()
        await context.close()
        await browser.close()

    deduped = deduplicate(all_records)
    if args.download_images and deduped:
        await download_images(deduped, output_dir / "images")

    write_outputs(deduped, output_dir)
    print(f"Wrote {len(deduped)} unique coupons to {output_dir / 'data.jsonl'} and {output_dir / 'data.csv'}")

    for sample in deduped[:3]:
        print(json.dumps(sample, ensure_ascii=False))


if __name__ == "__main__":
    asyncio.run(run())
