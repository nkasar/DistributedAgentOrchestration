"""Retrieval-augmented generation (RAG) for the Help Desk Agent, built with LangChain.

Pipeline: loaders (help guide Markdown + Wikivoyage) -> text splitters -> FastEmbed
embeddings -> Qdrant (embedded, hybrid dense + BM25) -> retriever -> ChatAnthropic
(Claude Sonnet) prompt chain with numbered citations. See docs/RAG.md.

The optional dependencies are imported lazily; ``available()`` says whether they are
installed (``pip install -r requirements.txt``).
"""
from __future__ import annotations

import importlib.util

REQUIRED = ("langchain_core", "langchain_qdrant", "langchain_text_splitters", "qdrant_client",
            "fastembed")


def available() -> bool:
    return all(importlib.util.find_spec(m) is not None for m in REQUIRED)
