"""LangChain ``Embeddings`` backed by FastEmbed (local ONNX models, no API key).

Claude models do not produce embeddings, so the vectors come from an open-source
model that runs on the CPU: BAAI/bge-small-en-v1.5 (384 dimensions, ~67 MB download,
cached under ``<rag_dir>/models``). Sonnet is used only to write the answers.

A tiny wrapper instead of ``langchain_community.embeddings.FastEmbedEmbeddings`` because
``langchain-community`` is being sunset.
"""
from __future__ import annotations

from typing import Any

from langchain_core.embeddings import Embeddings


class FastEmbedEmbeddings(Embeddings):
    def __init__(self, model_name: str = "BAAI/bge-small-en-v1.5", cache_dir: str | None = None,
                 threads: int | None = None, batch_size: int = 64):
        from fastembed import TextEmbedding

        self.model_name = model_name
        self.batch_size = batch_size
        self._model: Any = TextEmbedding(model_name=model_name, cache_dir=cache_dir, threads=threads)

    def embed_documents(self, texts: list[str]) -> list[list[float]]:
        # bge models use different prefixes for passages and queries; fastembed applies them
        return [v.tolist() for v in self._model.passage_embed(texts, batch_size=self.batch_size)]

    def embed_query(self, text: str) -> list[float]:
        return next(iter(self._model.query_embed(text))).tolist()
