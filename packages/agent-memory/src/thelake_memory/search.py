"""Derived FAISS generations for RDF builds. SQL determines eligible IDs."""

import hashlib
import math
import threading

import faiss
import numpy as np

from .ontology import Invalid, digest

# FAISS recommends 39 examples per centroid. 8-bit PQ has 256 centroids.
TRAIN_COUNT = 39 * 256


def normalized(vector):
    matrix = np.asarray(vector, dtype=np.float32).reshape(1, -1).copy()
    faiss.normalize_L2(matrix)
    return matrix


def checksum(labels, artifact):
    return hashlib.sha256(digest(labels).encode() + artifact).hexdigest()


class GraphSearch:
    def __init__(self):
        self.lock = threading.RLock()
        self.vectors = {}
        self.labels = {}
        self.index = None
        self.checksum = None

    def add(self, rid, vector):
        vector = normalized(vector)
        with self.lock:
            if self.index is not None and self.index.d != vector.shape[1]:
                raise Invalid("space dimensions differ")
            if self.vectors and next(iter(self.vectors.values())).shape != vector.shape:
                raise Invalid("space dimensions differ")
            if rid not in self.labels:
                self.vectors.setdefault(rid, vector)

    def missing(self, records, limit):
        with self.lock:
            result = []
            for row in records:
                if row.id not in self.vectors and row.id not in self.labels:
                    result.append(row)
                if len(result) == limit:
                    break
            return result

    def snapshot(self):
        """Train outside the SQL transaction. Densely label only complete inputs."""
        with self.lock:
            if not self.vectors or (
                self.index is None and len(self.vectors) < TRAIN_COUNT
            ):
                return None
            labels = [*self.labels, *self.vectors]
            matrix = np.concatenate(list(self.vectors.values()))
            previous = self.index
        if previous is None:
            dim = matrix.shape[1]
            index = faiss.IndexIVFPQ(
                faiss.IndexFlatIP(dim),
                dim,
                64,
                math.gcd(dim, 256),
                8,
                faiss.METRIC_INNER_PRODUCT,
            )
            index.train(matrix[:TRAIN_COUNT])
        else:
            index = faiss.clone_index(previous)
        index.add(matrix)
        index.make_direct_map()
        artifact = faiss.serialize_index(index).tobytes()
        return {
            "artifact": artifact,
            "labels": labels,
            "checksum": checksum(labels, artifact),
        }

    @classmethod
    def restore(cls, snapshot):
        labels, data = snapshot["labels"], snapshot["artifact"]
        if checksum(labels, data) != snapshot["checksum"] or len(set(labels)) != len(
            labels
        ):
            raise Invalid("invalid FAISS snapshot")
        instance = cls()
        instance.index = faiss.deserialize_index(np.frombuffer(data, dtype=np.uint8))
        if instance.index.ntotal != len(labels) or not instance.index.direct_map.type:
            raise Invalid("invalid FAISS label map")
        instance.labels = {rid: i for i, rid in enumerate(labels)}
        instance.checksum = snapshot["checksum"]
        return instance

    def distances(self, ids, query):
        probe = normalized(query)
        with self.lock:
            allowed = [rid for rid in ids if rid in self.vectors]
            matrix = (
                np.concatenate([self.vectors[rid] for rid in allowed])
                if allowed
                else None
            )
            indexed = {self.labels[rid]: rid for rid in ids if rid in self.labels}
        distances = {}
        if matrix is not None:
            if len(query) != matrix.shape[1]:
                raise Invalid("space dimensions differ")
            exact = faiss.IndexFlatIP(len(query))
            exact.add(matrix)
            scores, positions = exact.search(probe, len(allowed))
            distances.update(
                {
                    allowed[idx]: 1 - float(score)
                    for idx, score in zip(positions[0], scores[0], strict=True)
                }
            )
        if not indexed:
            return distances
        index = self.index
        if len(query) != index.d:
            raise Invalid("space dimensions differ")
        if len(indexed) <= 1024:
            for label, rid in indexed.items():
                distances[rid] = 1 - float(index.reconstruct(label) @ probe[0])
        else:
            # Exhaust all lists for full coverage of sparse grants. Apply
            # selection inside FAISS, never after a global top-k.
            params = faiss.SearchParametersIVF()
            params.nprobe = index.nlist
            selector = faiss.IDSelectorBatch(np.asarray(list(indexed), dtype="int64"))
            params.sel = selector
            scores, positions = index.search(probe, len(indexed), params=params)
            distances.update(
                {
                    indexed[idx]: 1 - float(score)
                    for idx, score in zip(positions[0], scores[0], strict=True)
                    if idx >= 0
                }
            )
        return distances
