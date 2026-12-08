"""Share immutable ANA node lookups across workflows reading the same node files."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass
from threading import Lock
from types import MappingProxyType
from weakref import WeakValueDictionary

import numpy as np
import pyarrow as pa  # type: ignore[import-untyped]
import pyarrow.compute as pc  # type: ignore[import-untyped]

from grapharrow.domain import DatasetFile
from grapharrow.use_cases.ana_resources import retained_size


@dataclass(frozen=True, slots=True, eq=False)
class _RangePositions(Mapping[int, int]):
    """Resolve consecutive node IDs without retaining a Python map per node."""

    ids: range

    def __getitem__(self, node_id: int) -> int:
        if node_id not in self.ids:
            raise KeyError(node_id)
        return int(node_id) - self.ids.start

    def __iter__(self) -> Iterator[int]:
        return iter(self.ids)

    def __len__(self) -> int:
        return len(self.ids)


@dataclass(frozen=True, slots=True, weakref_slot=True)
class AnaNodeLookup:
    positions: Mapping[int, int]
    label_ids: Mapping[str, Sequence[int]]
    retained_bytes: int


class AnaNodeLookupCache:
    """Share active lookups and optionally retain the most recent one within a budget."""

    def __init__(self, max_bytes: int = 0) -> None:
        self._entries: WeakValueDictionary[tuple[DatasetFile, ...], AnaNodeLookup] = (
            WeakValueDictionary()
        )
        self._max_bytes = max_bytes
        self._recent: AnaNodeLookup | None = None
        self._lock = Lock()

    def get_or_create(self, files: tuple[DatasetFile, ...], nodes: pa.Table) -> AnaNodeLookup:
        with self._lock:
            lookup = self._entries.get(files)
            if lookup is None:
                lookup = _build_lookup(nodes)
                self._entries[files] = lookup
            if self._max_bytes and self._recent is not lookup:
                # Include the weak-map key and the lookup wrapper in the retained entry.
                if lookup.retained_bytes + retained_size(files) + 1024 <= self._max_bytes:
                    self._recent = lookup
            return lookup


def _build_lookup(nodes: pa.Table) -> AnaNodeLookup:
    ids = nodes["node_id"]
    dense = _consecutive_ids(ids)
    label_column = nodes["labels"]
    if dense is not None and not label_column.null_count:
        lengths = pc.list_value_length(label_column)
        if pc.all(pc.equal(lengths, 1)).as_py():
            labels_present = pc.unique(pc.list_flatten(label_column))
            if len(labels_present) == 1 and not labels_present.null_count:
                single_label = {labels_present[0].as_py(): dense}
                positions = _RangePositions(dense)
                return AnaNodeLookup(
                    positions,
                    MappingProxyType(single_label),
                    retained_size((positions, single_label)),
                )

    by_id = {}
    labels: dict[str, list[int]] = defaultdict(list)
    for position, (node_id, node_labels) in enumerate(
        zip(ids.to_pylist(), label_column.to_pylist(), strict=True)
    ):
        if dense is None:
            by_id[node_id] = position
        for label in node_labels:
            labels[label].append(node_id)
    label_ids = {label: tuple(ids) for label, ids in labels.items()}
    return AnaNodeLookup(
        MappingProxyType(by_id) if dense is None else _RangePositions(dense),
        MappingProxyType(label_ids),
        retained_size((by_id if dense is None else _RangePositions(dense), label_ids)),
    )


def _consecutive_ids(ids: pa.ChunkedArray) -> range | None:
    if not len(ids) or ids.null_count or not pa.types.is_int64(ids.type):
        return None
    values = ids.to_numpy()
    start = int(values[0])
    if int(values[-1]) != start + len(values) - 1 or not np.all(np.diff(values) == 1):
        return None
    return range(start, start + len(values))
