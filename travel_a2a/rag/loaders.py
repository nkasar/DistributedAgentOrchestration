"""Document sources for the help desk, as LangChain ``Document``s.

* ``load_help_guides``: the travel service's own help center (Markdown files in
  ``rag/guides``, written for this sample, policies match how the demo behaves).
* ``WikivoyageLoader``: destination guides and travel topics from Wikivoyage
  (https://en.wikivoyage.org, CC BY-SA 4.0), fetched through the MediaWiki API. The
  attribution is kept in each chunk's metadata and shown with every answer.
"""
from __future__ import annotations

import json
import logging
import re
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Iterator

from langchain_core.document_loaders import BaseLoader
from langchain_core.documents import Document
from langchain_text_splitters import MarkdownHeaderTextSplitter, RecursiveCharacterTextSplitter

log = logging.getLogger(__name__)

GUIDES_DIR = Path(__file__).resolve().parent / "guides"
USER_AGENT = "travel-a2a-sample/1.0 (LangChain RAG demo)"
WIKIVOYAGE_LICENSE = "CC BY-SA 4.0"

# Wikivoyage articles for every city in the mock inventory, plus a few travel topics.
DEFAULT_WIKIVOYAGE_TITLES = [
    "New York City", "London", "Paris", "Tokyo", "San Francisco", "Los Angeles", "Chicago",
    "Seattle", "Boston", "Mumbai", "Delhi", "Dubai", "Singapore", "Rome", "Berlin", "Sydney",
    "Toronto", "Amsterdam", "Madrid", "Bangkok",
    "Flying", "Jet lag", "Travel insurance", "Packing list",
]
# Sections that rarely help a traveller's question (long listings, navigation)
_SKIP_SECTIONS = {"districts", "go next", "connect", "external links", "see also", "talk"}


# --------------------------------------------------------------------------- guides
def _front_matter(text: str) -> tuple[dict[str, str], str]:
    m = re.match(r"^---\s*\n(.*?)\n---\s*\n", text, re.S)
    if not m:
        return {}, text
    meta = dict(line.split(":", 1) for line in m.group(1).splitlines() if ":" in line)
    return {k.strip(): v.strip() for k, v in meta.items()}, text[m.end():]


def load_help_guides(directory: Path = GUIDES_DIR) -> list[Document]:
    """One Document per Markdown section (``#`` / ``##``)."""
    splitter = MarkdownHeaderTextSplitter(headers_to_split_on=[("#", "h1"), ("##", "h2")],
                                          strip_headers=False)
    docs: list[Document] = []
    for path in sorted(directory.glob("*.md")):
        meta, body = _front_matter(path.read_text(encoding="utf-8"))
        title = meta.get("title", path.stem.replace("-", " ").capitalize())
        for section in splitter.split_text(body):
            heading = section.metadata.get("h2") or section.metadata.get("h1") or title
            docs.append(Document(page_content=section.page_content, metadata={
                "source": "help-guide", "source_id": f"guide:{path.stem}", "title": title,
                "section": heading, "category": meta.get("category", ""),
                "url": f"travel_a2a/rag/guides/{path.name}", "license": "sample content",
            }))
    return docs


# ----------------------------------------------------------------------- wikivoyage
class WikivoyageLoader(BaseLoader):
    """Loads plain-text Wikivoyage articles, one Document per section."""

    API = "https://{lang}.wikivoyage.org/w/api.php"

    def __init__(self, titles: list[str] | None = None, lang: str = "en", timeout: float = 30,
                 pause: float = 2.0):
        self.titles = titles or DEFAULT_WIKIVOYAGE_TITLES
        self.lang = lang
        self.timeout = timeout
        self.pause = pause        # be polite to the public API
        self.failed: list[str] = []

    def _get(self, url: str, attempts: int = 5) -> dict:
        """GET with back-off: the public API answers 429 when called too quickly."""
        for attempt in range(attempts):
            req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
            try:
                with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                    return json.load(resp)
            except urllib.error.HTTPError as e:
                if e.code not in (429, 503) or attempt == attempts - 1:
                    raise
                retry_after = e.headers.get("Retry-After", "")
                wait = float(retry_after) if retry_after.isdigit() else 5.0 * (attempt + 1)
                log.info("Wikivoyage: HTTP %s, retrying in %.0fs", e.code, wait)
                time.sleep(min(wait, 60))
        raise RuntimeError("unreachable")

    def _fetch(self, title: str) -> tuple[str, str] | None:
        query = urllib.parse.urlencode({
            "action": "query", "prop": "extracts", "explaintext": 1, "exsectionformat": "wiki",
            "titles": title, "redirects": 1, "format": "json", "formatversion": 2})
        pages = self._get(self.API.format(lang=self.lang) + "?" + query).get("query", {}).get("pages", [])
        page = pages[0] if pages else {}
        if page.get("missing") or not page.get("extract"):
            return None
        return page["title"], page["extract"]

    def lazy_load(self) -> Iterator[Document]:
        for i, title in enumerate(self.titles):
            if i and self.pause:
                time.sleep(self.pause)
            try:
                fetched = self._fetch(title)
            except Exception as e:  # network errors: skip this article, keep going
                log.warning("Wikivoyage: cannot fetch %r: %s", title, e)
                self.failed.append(title)
                continue
            if fetched is None:
                log.warning("Wikivoyage: no article %r", title)
                self.failed.append(title)
                continue
            real_title, text = fetched
            url = f"https://{self.lang}.wikivoyage.org/wiki/" + urllib.parse.quote(real_title.replace(" ", "_"))
            for section, body in _sections(text):
                if section.lower() in _SKIP_SECTIONS or len(body) < 200:
                    continue
                yield Document(page_content=body, metadata={
                    "source": "wikivoyage", "source_id": f"wikivoyage:{real_title}",
                    "title": real_title, "section": section, "category": "destination",
                    "url": url, "license": WIKIVOYAGE_LICENSE,
                    "attribution": "Wikivoyage contributors"})


def _sections(text: str) -> Iterator[tuple[str, str]]:
    """Split a plain-text extract on its ``== Heading ==`` lines."""
    parts = re.split(r"^(={2,4})\s*(.+?)\s*\1\s*$", text, flags=re.M)
    yield "Overview", parts[0].strip()
    top = "Overview"
    for i in range(1, len(parts) - 2, 3):
        level, heading, body = len(parts[i]), parts[i + 1], parts[i + 2].strip()
        if level == 2:
            top = heading
            name = heading
        else:
            name = f"{top}: {heading}"
        if body:
            yield name, body


# ------------------------------------------------------------------------- chunking
def chunk_documents(docs: list[Document], chunk_size: int = 1000,
                    chunk_overlap: int = 150) -> list[Document]:
    """Split into retrieval-sized chunks. Each chunk starts with "Title > Section" so the
    embedding knows what it is about, and gets a stable ``chunk`` number per source."""
    splitter = RecursiveCharacterTextSplitter(chunk_size=chunk_size, chunk_overlap=chunk_overlap)
    chunks = splitter.split_documents(docs)
    counters: dict[str, int] = {}
    for c in chunks:
        sid = c.metadata["source_id"]
        c.metadata["chunk"] = counters.get(sid, 0)
        counters[sid] = c.metadata["chunk"] + 1
        header = f"{c.metadata['title']} > {c.metadata['section']}"
        if not c.page_content.startswith(header):
            c.page_content = f"{header}\n{c.page_content}"
    return chunks
