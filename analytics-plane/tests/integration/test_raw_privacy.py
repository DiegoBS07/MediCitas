"""No forbidden data in the raw zone (step 4.7; decision D09.1, contract C4; E2-10)."""

from __future__ import annotations

import gzip
import re

import pytest

from medicitas_analytics.application.extract_batch import ExtractBatch
from medicitas_analytics.config import AnalyticsConfig
from medicitas_analytics.domain.batches import ExtractionMode
from medicitas_analytics.domain.manifest import MANIFEST_FILE_NAME
from medicitas_analytics.domain.sources import ALL_SOURCES, FORBIDDEN_FIELD_SUFFIX, FORBIDDEN_FIELDS, is_forbidden_field
from medicitas_analytics.infrastructure.raw import RawBatchInspector

# Any JSON key that is a forbidden column (C4): "patient_id": ..., "booked_by_subject": ...
FORBIDDEN_KEY = re.compile(
    r'"(?:' + "|".join(sorted(FORBIDDEN_FIELDS)) + r'|[a-z_]*' + FORBIDDEN_FIELD_SUFFIX + r')"\s*:'
)


@pytest.mark.e2("E2-10")
def test_raw_files_hold_exactly_the_contract_fields(
    clean_test_space: AnalyticsConfig, extractor: ExtractBatch, inspector: RawBatchInspector,
) -> None:
    """Preparation: an initial batch of every source. Expected: every record of every source has
    exactly the C4 fields, none of them forbidden, and no forbidden column appears as a key anywhere
    in the raw parts or manifests. Requirement: E2-10 (no clinical notes, identifiers or contacts
    are copied out of the OLTP)."""
    batch_id = extractor.run(ExtractionMode.INITIAL).batch_id

    for spec in ALL_SOURCES:
        source = spec.source.value
        records = list(inspector.iter_records(source, batch_id))
        assert records, f"{source} produced no records"
        assert all(tuple(record) == spec.field_names for record in records), source
        assert not any(is_forbidden_field(name) for name in spec.field_names)

        for path in clean_test_space.lake.raw_batch(source, batch_id).iterdir():
            raw = path.read_bytes()
            content = (raw if path.name == MANIFEST_FILE_NAME else gzip.decompress(raw)).decode("utf-8")
            assert FORBIDDEN_KEY.search(content) is None, path
