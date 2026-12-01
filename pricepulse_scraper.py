"""
PricePulse — E-Commerce Price & Stock Scraper Pipeline
======================================================
Clean Python scraper and price-delta monitor featuring:
- Polite HTTP fetching with configurable rate limiting & exponential backoff
- Structured product & competitor price extraction
- Price-drop / out-of-stock delta detection against prior snapshot
- Clean CSV and JSON report export
"""

from __future__ import annotations

import csv
import json
import logging
import time
from dataclasses import dataclass, asdict
from datetime import datetime, timezone
from html.parser import HTMLParser
from pathlib import Path
from typing import Iterable
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)
logger = logging.getLogger("pricepulse")


@dataclass
class ProductRecord:
    sku: str
    title: str
    vendor: str
    price: float
    previous_price: float | None
    in_stock: bool
    url: str
    scraped_at: str

    @property
    def delta_pct(self) -> float:
        if not self.previous_price or self.previous_price <= 0:
            return 0.0
        return round(((self.price - self.previous_price) / self.previous_price) * 100, 2)


class SimpleCatalogParser(HTMLParser):
    """Lightweight HTML parser extracting product cards marked with data-sku attributes."""

    def __init__(self) -> None:
        super().__init__()
        self.items: list[dict[str, str]] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        attr_map = dict(attrs)
        if tag == "div" and "data-sku" in attr_map:
            self.items.append(
                {
                    "sku": attr_map.get("data-sku", ""),
                    "title": attr_map.get("data-title", "Unknown Item"),
                    "price": attr_map.get("data-price", "0"),
                    "stock": attr_map.get("data-stock", "true"),
                }
            )


class PriceMonitorPipeline:
    def __init__(self, delay_seconds: float = 1.2, max_retries: int = 3) -> None:
        self.delay_seconds = delay_seconds
        self.max_retries = max_retries

    def fetch_html(self, url: str) -> str:
        req = Request(
            url,
            headers={"User-Agent": "PricePulseBot/1.0 (+https://example.com/bot)"},
        )
        for attempt in range(1, self.max_retries + 1):
            try:
                with urlopen(req, timeout=12) as resp:
                    return resp.read().decode("utf-8", errors="replace")
            except (HTTPError, URLError) as exc:
                logger.warning("Fetch failed (%s/%s) for %s: %s", attempt, self.max_retries, url, exc)
                time.sleep(self.delay_seconds * attempt)
        raise RuntimeError(f"Unable to fetch {url} after {self.max_retries} attempts")

    def detect_changes(
        self,
        raw_items: Iterable[dict[str, str]],
        vendor: str,
        source_url: str,
        previous_prices: dict[str, float],
    ) -> list[ProductRecord]:
        now = datetime.now(timezone.utc).isoformat()
        records: list[ProductRecord] = []
        seen_skus: set[str] = set()

        for item in raw_items:
            sku = item["sku"].strip()
            if not sku or sku in seen_skus:
                continue
            seen_skus.add(sku)
            price = float(item["price"])
            prev = previous_prices.get(sku)
            records.append(
                ProductRecord(
                    sku=sku,
                    title=item["title"].strip(),
                    vendor=vendor,
                    price=price,
                    previous_price=prev,
                    in_stock=item.get("stock", "true").lower() == "true",
                    url=source_url,
                    scraped_at=now,
                )
            )
        return records

    @staticmethod
    def export_csv(records: list[ProductRecord], output_path: Path) -> None:
        output_path.parent.mkdir(parents=True, exist_ok=True)
        with output_path.open("w", newline="", encoding="utf-8") as fh:
            writer = csv.writer(fh)
            writer.writerow(
                ["SKU", "Product", "Vendor", "Price", "Prev Price", "Delta %", "In Stock", "Scraped At"]
            )
            for rec in records:
                writer.writerow(
                    [
                        rec.sku,
                        rec.title,
                        rec.vendor,
                        f"{rec.price:.2f}",
                        f"{rec.previous_price:.2f}" if rec.previous_price is not None else "",
                        f"{rec.delta_pct:+.2f}%",
                        "Yes" if rec.in_stock else "No",
                        rec.scraped_at,
                    ]
                )

    @staticmethod
    def export_json(records: list[ProductRecord], output_path: Path) -> None:
        output_path.parent.mkdir(parents=True, exist_ok=True)
        payload = [
            {**asdict(rec), "delta_pct": rec.delta_pct}
            for rec in records
        ]
        output_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")


if __name__ == "__main__":
    sample_html = """
    <div data-sku="SKU-4012" data-title="Sony WH-1000XM5 Headphones" data-price="328.00" data-stock="true"></div>
    <div data-sku="SKU-4088" data-title="Keychron Q1 Pro Mechanical Keyboard" data-price="189.00" data-stock="true"></div>
    <div data-sku="SKU-4105" data-title="Dell UltraSharp 27 4K Monitor" data-price="549.00" data-stock="false"></div>
    """
    parser = SimpleCatalogParser()
    parser.feed(sample_html)
    pipeline = PriceMonitorPipeline()
    prev_snapshot = {"SKU-4012": 379.00, "SKU-4088": 199.00, "SKU-4105": 529.00}
    results = pipeline.detect_changes(parser.items, "TechStore", "https://example.com/catalog", prev_snapshot)
    pipeline.export_csv(results, Path("output/price_report.csv"))
    pipeline.export_json(results, Path("output/price_report.json"))
    logger.info("Exported %d normalized SKU records.", len(results))
