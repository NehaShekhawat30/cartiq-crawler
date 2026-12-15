from typing import Dict
import logging
from sqlalchemy import select
from models.crawl import URL, URLType
from database import AsyncSessionLocal
import hashlib

logger = logging.getLogger(__name__)


async def parse_sitemap(content: str, domain_id: int) -> Dict:
    """Parse sitemap content and extract valid URLs, skipping malformed entries."""
    import xml.etree.ElementTree as ET

    logger.info("Starting sitemap parsing")
    try:
        root = ET.fromstring(content)
        urls_found = []
        urls_skipped = 0

        # Handle both sitemap index and regular sitemaps.
        if "sitemapindex" in root.tag:
            logger.info("Processing sitemap index")
            entries = root.findall(".//{*}sitemap")
            url_type = URLType.SITEMAP
            content_category = "sitemap"
        else:
            logger.info("Processing regular sitemap")
            entries = root.findall(".//{*}url")
            url_type = URLType.PAGE
            content_category = None

        for entry in entries:
            loc = entry.find("{*}loc")
            page_url = (loc.text or "").strip() if loc is not None else ""
            if not page_url:
                urls_skipped += 1
                logger.warning("Skipping sitemap entry without a valid <loc> value")
                continue

            logger.debug("Found sitemap URL: %s", page_url)
            urls_found.append({
                "url": page_url,
                "url_type": url_type,
                "content_category": content_category,
                "url_frequency": 20,
            })

        logger.info("Found %s URLs; skipped %s malformed entries", len(urls_found), urls_skipped)

        bulk_url_hashes = set()
        # Insert new URLs into database.
        async with AsyncSessionLocal() as db:
            new_urls_count = 0
            for url_data in urls_found:
                url_hash = hashlib.md5(url_data["url"].encode()).hexdigest()
                logger.debug("URL and hash: %s, %s", url_data["url"], url_hash)
                existing_url = await db.execute(
                    select(URL).where(URL.url_hash == url_hash)
                )
                if not existing_url.scalar_one_or_none() and url_hash not in bulk_url_hashes:
                    new_url = URL(
                        url=url_data["url"],
                        url_type=url_data["url_type"],
                        content_category=url_data["content_category"],
                        url_frequency=url_data["url_frequency"],
                        url_hash=url_hash,
                        domain_id=domain_id,
                    )
                    db.add(new_url)
                    bulk_url_hashes.add(url_hash)
                    new_urls_count += 1
                    logger.debug("Added new URL to database: %s", url_data["url"])
                else:
                    logger.debug("URL already exists in database: %s", url_data["url"])

            await db.commit()
            logger.info("Successfully added %s new URLs to database", new_urls_count)

        return {
            "status": "success",
            "urls_found": len(urls_found),
            "urls_skipped": urls_skipped,
            "urls": urls_found,
        }

    except Exception as e:
        logger.error("Error parsing sitemap: %s", str(e), exc_info=True)
        return {
            "status": "error",
            "error": str(e),
        }
