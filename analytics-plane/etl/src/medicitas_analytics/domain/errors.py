"""Failures that retrying cannot fix (step 8.4; decision D06.5).

A ``DataError`` means the input or the state is wrong — a batch that fails validation, staging that
does not reconcile, a publication that breaks a check, a publication in the wrong state, a lease held
by another run. Running the same task again would fail the same way, so the jobs exit with code 3
and the DAG fails the task without retries (``AirflowFailException``). Any other failure (a lost
connection, a killed process, an injected fault) exits with 1 and is retried with backoff.
"""

from __future__ import annotations


class DataError(RuntimeError):
    """A failure of the data or of the pipeline state: not retryable."""
