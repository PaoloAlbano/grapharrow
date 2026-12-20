"""Low-level adapter around PyArrow Parquet operations."""

from __future__ import annotations

from collections.abc import Generator, Sequence
from pathlib import Path
from typing import Any

import pyarrow as pa  # type: ignore[import-untyped]
import pyarrow.dataset as ds  # type: ignore[import-untyped]
import pyarrow.parquet as pq  # type: ignore[import-untyped]

from grapharrow.adapters.filesystem import FileSystemAdapter
from grapharrow.adapters.scan_filter import dataset_filter
from grapharrow.domain.scan import ScanPredicate


class ParquetAdapter:
    """Encapsulate PyArrow Parquet reads and writes behind a small adapter."""

    def __init__(
        self, filesystem: FileSystemAdapter | None = None, *, filter_pushdown_enabled: bool = True
    ) -> None:
        self._filesystem = filesystem or FileSystemAdapter()
        self.filter_pushdown_enabled = filter_pushdown_enabled

    def read_table(
        self,
        path: str | Path | pa.NativeFile,
        *,
        schema: pa.Schema | None = None,
    ) -> pa.Table:
        """Read a Parquet table from ``path``."""

        if isinstance(path, pa.NativeFile):
            return pq.read_table(path, schema=schema)
        filesystem, normalized_path = self._filesystem.resolve(path)
        return pq.read_table(normalized_path, schema=schema, filesystem=filesystem)

    def write_table(self, table: pa.Table, path: str | Path, **kwargs: Any) -> None:
        """Write ``table`` to ``path`` as Parquet."""

        filesystem, normalized_path = self._filesystem.resolve(path)
        pq.write_table(table, normalized_path, filesystem=filesystem, **kwargs)

    def read_file_metadata(self, path: str | Path) -> pq.FileMetaData:
        """Read a Parquet footer without decoding its rows."""
        filesystem, normalized_path = self._filesystem.resolve(path)
        return pq.read_metadata(normalized_path, filesystem=filesystem)

    def read_row_groups(
        self,
        path: str | Path,
        indices: list[int],
        *,
        metadata: pq.FileMetaData,
        columns: list[str],
    ) -> pa.Table:
        """Coalesce reads for selected row groups using an already opened footer."""
        filesystem, normalized_path = self._filesystem.resolve(path)
        with pq.ParquetFile(
            normalized_path, filesystem=filesystem, metadata=metadata, pre_buffer=True
        ) as reader:
            return reader.read_row_groups(indices, columns=columns)

    def read_dataset_table(
        self,
        paths: list[str | Path],
        *,
        schema: pa.Schema | None = None,
        columns: list[str] | None = None,
        predicates: Sequence[ScanPredicate] = (),
    ) -> pa.Table:
        """Read one logical Parquet dataset from ``paths`` using ``pyarrow.dataset``."""

        if not paths:
            return pa.Table.from_pylist([], schema=schema)

        filesystem = None
        normalized_paths: list[str] = []
        for path in paths:
            resolved_filesystem, normalized_path = self._filesystem.resolve(path)
            if filesystem is None:
                filesystem = resolved_filesystem
            normalized_paths.append(normalized_path)

        dataset = ds.dataset(
            normalized_paths,
            filesystem=filesystem,
            format="parquet",
            schema=schema,
        )
        return self._scan_dataset(dataset, columns, predicates)

    def scan_materialized(
        self,
        table: pa.Table,
        *,
        columns: list[str] | None = None,
        predicates: Sequence[ScanPredicate] = (),
    ) -> pa.Table:
        """Apply the same projections and predicates to a cached Parquet read."""
        if columns is None and (not predicates or not self.filter_pushdown_enabled):
            return table
        return self._scan_dataset(ds.dataset(table), columns, predicates)

    def _scan_dataset(
        self,
        dataset: ds.Dataset,
        columns: list[str] | None,
        predicates: Sequence[ScanPredicate],
    ) -> pa.Table:
        expression = (
            dataset_filter(dataset.schema, predicates) if self.filter_pushdown_enabled else None
        )
        try:
            return dataset.scanner(columns=columns, filter=expression).to_table()
        except (pa.ArrowInvalid, pa.ArrowNotImplementedError, pa.ArrowTypeError):
            if expression is None:
                raise
            # Keep unsupported scanner kernels and schema coercions on the residual path.
            return dataset.scanner(columns=columns).to_table()

    def read_dataset_schema(self, paths: list[str | Path]) -> pa.Schema:
        """Inspect projection types and encoding metadata without reading data rows."""
        if not paths:
            return pa.schema([])
        filesystem = None
        normalized = []
        for path in paths:
            resolved_filesystem, location = self._filesystem.resolve(path)
            if filesystem is None:
                filesystem = resolved_filesystem
            normalized.append(location)
        return ds.dataset(normalized, filesystem=filesystem, format="parquet").schema

    def iter_dataset_batches(
        self,
        paths: list[str | Path],
        *,
        columns: list[str],
        predicates: Sequence[ScanPredicate] = (),
        batch_size: int = 65536,
    ) -> Generator[pa.RecordBatch, None, None]:
        """Yield ordered batches without materializing the complete dataset."""
        if not paths:
            return
        filesystem = None
        normalized = []
        for path in paths:
            resolved, location = self._filesystem.resolve(path)
            if filesystem is None:
                filesystem = resolved
            normalized.append(location)
        dataset = ds.dataset(normalized, filesystem=filesystem, format="parquet")
        expression = (
            dataset_filter(dataset.schema, predicates) if self.filter_pushdown_enabled else None
        )
        # Dataset scanners may decode an entire row group before slicing tiny
        # batches. Use the Parquet batch reader for a genuinely bounded prefix.
        # Predicates prune row groups only; callers retain the complete residual.
        for fragment in dataset.get_fragments():
            try:
                selected = fragment.split_by_row_group(filter=expression)
            except (pa.ArrowInvalid, pa.ArrowNotImplementedError, pa.ArrowTypeError):
                selected = fragment.split_by_row_group()
            row_groups = [group.id for part in selected for group in part.row_groups]
            if not row_groups:
                continue
            with pq.ParquetFile(fragment.path, filesystem=filesystem, pre_buffer=False) as reader:
                yield from reader.iter_batches(
                    batch_size=batch_size,
                    row_groups=row_groups,
                    columns=columns,
                    use_threads=False,
                )
