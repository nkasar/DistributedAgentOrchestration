"""The knowledge base: a Qdrant collection behind LangChain's ``QdrantVectorStore``.

Qdrant runs embedded ("local mode": ``QdrantClient(path=...)``), so there is no server
to run; the collection is stored under ``<rag_dir>/qdrant``. Search is hybrid by
default: dense vectors (FastEmbed bge-small) plus BM25 sparse vectors, fused by Qdrant,
so exact words such as "ESTA" or "carry-on" are found as well as paraphrases.

Local mode allows one process at a time per directory. The web app and ``serve help``
each open it once; stop them before running ``python main.py ingest``.
"""
from __future__ import annotations

import logging
import threading
import uuid
from pathlib import Path
from typing import Any, Iterable

from langchain_core.documents import Document
from langchain_core.embeddings import Embeddings
from langchain_qdrant import QdrantVectorStore, RetrievalMode
from qdrant_client import QdrantClient, models

log = logging.getLogger(__name__)

COLLECTION = "travel_help"
DENSE, SPARSE = "dense", "sparse"


class KnowledgeBase:
    def __init__(self, embeddings: Embeddings, path: str | None = None, sparse: Any = None,
                 collection: str = COLLECTION):
        """``path=None`` keeps everything in memory (tests)."""
        if path:
            Path(path).mkdir(parents=True, exist_ok=True)
        self.client = QdrantClient(path=path) if path else QdrantClient(location=":memory:")
        self.embeddings = embeddings
        self.sparse = sparse
        self.collection = collection
        self._store: QdrantVectorStore | None = None
        self._lock = threading.RLock()   # the embedded client is not built for concurrent use

    # -------------------------------------------------------------- collection
    def _exists(self) -> bool:
        return self.client.collection_exists(self.collection)

    def _create(self) -> None:
        dims = len(self.embeddings.embed_query("dimension probe"))
        self.client.create_collection(
            self.collection,
            vectors_config={DENSE: models.VectorParams(size=dims, distance=models.Distance.COSINE)},
            sparse_vectors_config=(
                {SPARSE: models.SparseVectorParams(modifier=models.Modifier.IDF)}
                if self.sparse is not None else None))
        # (With a Qdrant server you would also add a keyword payload index on
        # metadata.source_id; embedded local mode ignores payload indexes.)

    @property
    def store(self) -> QdrantVectorStore:
        with self._lock:
            if self._store is None:
                if not self._exists():
                    self._create()
                self._store = QdrantVectorStore(
                    client=self.client, collection_name=self.collection, embedding=self.embeddings,
                    retrieval_mode=RetrievalMode.HYBRID if self.sparse is not None else RetrievalMode.DENSE,
                    vector_name=DENSE, sparse_embedding=self.sparse, sparse_vector_name=SPARSE)
            return self._store

    def reset(self) -> None:
        with self._lock:
            if self._exists():
                self.client.delete_collection(self.collection)
            self._store = None

    # ---------------------------------------------------------------- writing
    def add(self, chunks: list[Document]) -> int:
        """Upsert chunks. Each source (one guide file or one Wikivoyage article) is replaced
        as a whole, so re-ingesting never leaves stale chunks behind."""
        with self._lock:
            store = self.store
            for source_id in sorted({c.metadata["source_id"] for c in chunks}):
                self.client.delete(self.collection, points_selector=models.FilterSelector(
                    filter=models.Filter(must=[models.FieldCondition(
                        key="metadata.source_id", match=models.MatchValue(value=source_id))])))
            ids = [str(uuid.uuid5(uuid.NAMESPACE_URL, f"{c.metadata['source_id']}#{c.metadata['chunk']}"))
                   for c in chunks]
            for start in range(0, len(chunks), 128):
                store.add_documents(chunks[start:start + 128], ids=ids[start:start + 128])
            return len(chunks)

    # ---------------------------------------------------------------- reading
    def count(self) -> int:
        with self._lock:
            return self.client.count(self.collection).count if self._exists() else 0

    def sources(self) -> dict[str, int]:
        """Chunks per source_id (for ``ingest --stats``)."""
        counts: dict[str, int] = {}
        with self._lock:
            if not self._exists():
                return counts
            offset = None
            while True:
                points, offset = self.client.scroll(self.collection, limit=256, offset=offset,
                                                    with_payload=["metadata.source_id"])
                for p in points:
                    sid = (p.payload or {}).get("metadata", {}).get("source_id", "?")
                    counts[sid] = counts.get(sid, 0) + 1
                if offset is None:
                    return counts

    def search(self, query: str, k: int = 4, source: str | None = None) -> list[Document]:
        """Top-k chunks; ``source`` limits the search to "help-guide" or "wikivoyage"."""
        if k <= 0:
            return []
        flt = None
        if source:
            flt = models.Filter(must=[models.FieldCondition(
                key="metadata.source", match=models.MatchValue(value=source))])
        with self._lock:
            if not self._exists():
                return []
            return self.store.similarity_search(query, k=k, filter=flt)

    def as_retriever(self, k: int = 4):
        return self.store.as_retriever(search_kwargs={"k": k})

    def close(self) -> None:
        with self._lock:
            self.client.close()


def open_knowledge_base(settings, embeddings: Embeddings | None = None,
                        sparse: Any = "default", in_memory: bool = False) -> KnowledgeBase:
    """The persistent knowledge base described by ``settings`` (FastEmbed models)."""
    models_dir = str(Path(settings.rag_dir) / "models")
    if embeddings is None:
        from .embeddings import FastEmbedEmbeddings
        embeddings = FastEmbedEmbeddings(settings.embed_model, cache_dir=models_dir)
    if sparse == "default":
        sparse = None
        if settings.rag_hybrid:
            from langchain_qdrant import FastEmbedSparse
            sparse = FastEmbedSparse(model_name="Qdrant/bm25", cache_dir=models_dir)
    path = None if in_memory else str(Path(settings.rag_dir) / "qdrant")
    return KnowledgeBase(embeddings, path=path, sparse=sparse)


def ingest(kb: KnowledgeBase, docs: Iterable[Document], chunk_size: int = 1000) -> int:
    from .loaders import chunk_documents
    chunks = chunk_documents(list(docs), chunk_size=chunk_size)
    return kb.add(chunks) if chunks else 0
