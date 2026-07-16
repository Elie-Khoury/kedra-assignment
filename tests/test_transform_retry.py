"""The transform's I/O retry policy (`_is_transient` / `_retry_io`).

Regression guard for the bug where the retry predicate named Python's builtin
error types (ConnectionError/TimeoutError/OSError). pymongo and botocore raise
their OWN error types, which don't inherit from those builtins — so a transient
Mongo/MinIO blip was never retried. These tests fail on that old predicate.
"""

import pytest
from botocore.exceptions import ClientError, EndpointConnectionError
from pymongo.errors import DuplicateKeyError, ServerSelectionTimeoutError

from wrc_pipeline.transform.run import _is_transient, _retry_io


def _client_error() -> ClientError:
    # A minimal, valid botocore ClientError (as raised by a MinIO/S3 call).
    return ClientError({"Error": {"Code": "500", "Message": "boom"}}, "GetObject")


# -- the classifier: what we retry vs what we don't -------------------------
def test_transient_true_for_real_driver_errors():
    # Exactly what pymongo (Mongo) and botocore (MinIO) raise on a network blip
    # — and exactly what the old builtin-only predicate missed.
    assert _is_transient(ServerSelectionTimeoutError("mongo unreachable"))
    assert _is_transient(EndpointConnectionError(endpoint_url="http://minio:9000"))
    assert _is_transient(_client_error())


def test_transient_false_for_non_retriable_errors():
    # A duplicate write can't succeed on a retry, so we don't waste attempts.
    assert not _is_transient(DuplicateKeyError("already exists"))
    # An unrelated programming error isn't an I/O blip either.
    assert not _is_transient(ValueError("nope"))


# -- the decorator actually honours the classifier --------------------------
def test_retry_io_retries_a_transient_error_then_succeeds(monkeypatch):
    monkeypatch.setattr("time.sleep", lambda *_: None)  # skip the real backoff wait
    calls = {"n": 0}

    @_retry_io
    def flaky():
        calls["n"] += 1
        if calls["n"] < 3:
            raise ServerSelectionTimeoutError("blip")
        return "ok"

    assert flaky() == "ok"
    assert calls["n"] == 3  # the first two failures were retried


def test_retry_io_does_not_retry_a_duplicate_write(monkeypatch):
    monkeypatch.setattr("time.sleep", lambda *_: None)
    calls = {"n": 0}

    @_retry_io
    def always_duplicate():
        calls["n"] += 1
        raise DuplicateKeyError("already exists")

    with pytest.raises(DuplicateKeyError):
        always_duplicate()
    assert calls["n"] == 1  # gave up immediately, no wasted retries
