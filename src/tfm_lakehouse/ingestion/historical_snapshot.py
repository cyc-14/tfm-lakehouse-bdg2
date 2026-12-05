"""Explicit Bronze identity over one retained Delta snapshot."""

from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import re
import stat
from urllib.parse import unquote, urlsplit
from uuid import UUID

from pyspark.sql.types import StructType

from tfm_lakehouse.config import project_protected_roots
from tfm_lakehouse.ingestion.snapshot import SnapshotError, _same_configuration, _validate_tables

_VERSION = 1
_ID = re.compile(r"[A-Za-z0-9_-]{1,128}")
_SHA256 = re.compile(r"[0-9a-f]{64}")
_PART = re.compile(r"part-[A-Za-z0-9_.-]+\.parquet")
_JSON_LIMIT = 2 * 1024**2


def identity_sha256(value: dict) -> str:
    """Canonical identity digest; distinguish JSON booleans from integers."""
    raw = json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
    return hashlib.sha256(raw).hexdigest()


def _require(condition, message):
    if not condition:
        raise SnapshotError(message)


def _unique_pairs(pairs):
    result = {}
    for key, value in pairs:
        _require(key not in result, "Duplicate historical JSON field")
        result[key] = value
    return result


def _object(raw):
    value = json.loads(raw, object_pairs_hook=_unique_pairs)
    _require(isinstance(value, dict), "Historical JSON record is not an object")
    return value


def _synthetic(config):
    _require(config.data_kind == "synthetic" and "TFM_REAL_CONFIG" not in os.environ,
             "Historical identity currently requires a synthetic configuration")
    # The existing synthetic calibration namespace is permitted; protected
    # originals, real publications, and real evidence are outside this API.
    for protected in project_protected_roots():
        scope = (protected / "real" if protected.name == "lakehouse" else protected).resolve()
        for candidate in (config.raw_root.resolve(), config.lakehouse_root.resolve()):
            _require(not (candidate.is_relative_to(scope) or scope.is_relative_to(candidate)),
                     "Synthetic historical path overlaps a protected root")
    config.validate()


@contextmanager
def _regular(path: Path):
    # Check lexical components as well as the opened descriptor. The caller
    # still requires a cooperating workspace, not hostile concurrent writers.
    _require(path.is_absolute() and ".." not in path.parts, "Unsafe historical path")
    for parent in path.parents:
        _require(stat.S_ISDIR(parent.lstat().st_mode), "Unsafe historical path component")
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as stream:
        info = os.fstat(stream.fileno())
        _require(stat.S_ISREG(info.st_mode) and info.st_nlink == 1, "Unsafe historical file")
        yield stream
        after = os.fstat(stream.fileno())
        _require(os.path.samestat(info, path.lstat()) and info.st_size == after.st_size
                 and info.st_mtime_ns == after.st_mtime_ns and info.st_ctime_ns == after.st_ctime_ns,
                 "Historical file changed while being read")


def _manifest(config, publication_id, expected_sha):
    _require(isinstance(publication_id, str) and _ID.fullmatch(publication_id)
             and isinstance(expected_sha, str) and _SHA256.fullmatch(expected_sha),
             "Invalid historical publication ID or manifest SHA-256")
    path = (config.namespace / "_runs" / f"{publication_id}.json").absolute()
    with _regular(path) as stream:
        raw = stream.read(_JSON_LIMIT + 1)
    _require(len(raw) <= _JSON_LIMIT and hashlib.sha256(raw).hexdigest() == expected_sha,
             "Historical Bronze manifest SHA-256 differs")
    report = _object(raw)
    _require(_same_configuration(report, config) and report.get("run_id") == publication_id
             and report.get("status") == "passed", "Historical Bronze manifest identity differs")
    _validate_tables(report, config, path)
    return path, report


def _file_sha256(path):
    with _regular(path) as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def _snapshot(config, report, item):
    version = item.get("delta_version")
    count = item.get("output_rows")
    source_sha = item.get("source_sha256")
    _require(item.get("status") == "verified" and type(version) is int and version >= 0
             and type(count) is int and count > 0 and isinstance(source_sha, str) and _SHA256.fullmatch(source_sha),
             "Invalid historical Bronze version, count or source SHA-256")
    table = config.table_path(item["name"]).absolute()
    logs, active = {}, set()
    metadata, protocol, commit = None, None, None
    for revision in range(version + 1):
        relative = f"_delta_log/{revision:020d}.json"
        digest = hashlib.sha256()
        with _regular(table / relative) as stream:
            seen = set()
            acted_on = set()
            while line := stream.readline(_JSON_LIMIT + 1):
                _require(len(line) <= _JSON_LIMIT, "Historical Delta log line exceeds limit")
                digest.update(line)
                action = _object(line)
                _require(len(action) == 1, "Invalid historical Delta action")
                kind, data = next(iter(action.items()))
                if kind in ("protocol", "metaData", "commitInfo"):
                    _require(kind not in seen and isinstance(data, dict), "Ambiguous historical Delta action")
                    seen.add(kind)
                    if kind == "protocol":
                        protocol = data
                        _require(identity_sha256(protocol) ==
                                 identity_sha256({"minReaderVersion": 1, "minWriterVersion": 2}),
                                 "Unsupported historical Bronze Delta protocol")
                    elif kind == "metaData":
                        metadata = data
                        _require(not metadata.get("partitionColumns")
                                 and metadata.get("configuration", {}).get("delta.columnMapping.mode", "none") == "none"
                                 and metadata.get("format", {}).get("provider") == "parquet",
                                 "Unsupported historical Bronze physical schema")
                    elif revision == version:
                        commit = data
                elif kind in ("add", "remove"):
                    name = data["path"]
                    _require(isinstance(name, str) and _PART.fullmatch(name)
                             and not data.get("partitionValues") and not data.get("deletionVector"),
                             "Unsupported historical Bronze data file")
                    _require(name not in acted_on and ((kind == "remove") == (name in active)),
                             "Ambiguous historical Bronze file action")
                    acted_on.add(name)
                    if kind == "add":
                        active.add(name)
                    else:
                        active.remove(name)
                elif kind != "txn":
                    raise SnapshotError(f"Unsupported historical Delta action: {kind}")
        if revision == 0:
            _require(metadata is not None and protocol is not None, "Historical Bronze version 0 is incomplete")
        logs[relative] = digest.hexdigest()
    _require(metadata is not None and protocol is not None and commit is not None and active,
             "Historical Bronze transaction log is incomplete")
    uuid = metadata.get("id")
    try:
        valid_uuid = isinstance(uuid, str) and str(UUID(uuid)) == uuid
    except ValueError:
        valid_uuid = False
    _require(valid_uuid, "Historical Bronze table UUID is missing or invalid")
    schema = _object(metadata["schemaString"])
    _require(identity_sha256(schema) == identity_sha256(item["output_schema"]),
             "Historical Bronze schema differs")
    expected = {
        "run_id": report["run_id"], "table_name": item["name"], "source_sha256": source_sha,
        "data_kind": config.data_kind, "dataset_reference": config.dataset_reference,
    }
    _require(commit.get("userMetadata") == json.dumps(expected, sort_keys=True),
             "Historical Bronze commit identity differs")
    data_files = {name: _file_sha256(table / name) for name in sorted(active)}
    return {
        "table_path": str(table), "delta_table_id": uuid, "delta_version": version, "output_rows": count,
        "schema_sha256": identity_sha256(schema), "commit_sha256": logs[relative],
        "commit_metadata": expected, "log_files": logs, "data_files": data_files,
    }


def _inspect(config, publication_id, manifest_sha256):
    try:
        path, report = _manifest(config, publication_id, manifest_sha256)
        tables = {item["name"]: _snapshot(config, report, item) for item in report["tables"]}
    except (OSError, ValueError, KeyError, TypeError, AttributeError) as exc:
        raise SnapshotError("Required historical manifest, version or snapshot file is unavailable or invalid") from exc
    return {
        "identity_version": _VERSION, "publication_id": publication_id,
        "manifest_path": str(path.absolute()), "manifest_sha256": manifest_sha256, "tables": tables,
    }, report


def _local_file(uri):
    value = urlsplit(uri)
    _require(value.scheme == "file" and not value.netloc and not value.query and not value.fragment,
             "Unexpected historical Spark input URI")
    return str(Path(unquote(value.path)))


def _frames(spark, snapshot, report):
    frames = {}
    for item in report["tables"]:
        name = item["name"]
        identity = snapshot["tables"][name]
        paths = [str(Path(identity["table_path"]) / file) for file in identity["data_files"]]
        try:
            # Read only files selected by replay; cache or newer Delta checkpoints
            # cannot change the active set. This profile permits no row masks.
            reader = (spark.read.option("__globPaths__", "false").option("ignoreMissingFiles", "false")
                      .option("ignoreCorruptFiles", "false").option("mergeSchema", "true"))
            if report["data_kind"] == "real":
                # Hadoop's checksum sidecars are outside the pinned active set.
                reader = reader.options(**{'fs.file.impl': 'org.apache.hadoop.fs.RawLocalFileSystem',
                                           'fs.file.impl.disable.cache': 'true'})
            frame = reader.parquet(*paths)
            _require(sorted(_local_file(uri) for uri in frame.inputFiles()) == sorted(paths),
                     f"Historical Spark active file list differs for {name}")
            schema = StructType.fromJson(item["output_schema"])
            _require(frame.schema == schema and frame.count() == identity["output_rows"],
                     f"Historical Bronze data do not match schema or count for {name}")
        except SnapshotError:
            raise
        except Exception as exc:
            raise SnapshotError(f"Cannot read historical Bronze table {name}") from exc
        frames[name] = frame
    return frames


def _match(expected, actual):
    _require(identity_sha256({k: v for k, v in expected.items() if k != "tables"}) ==
             identity_sha256({k: v for k, v in actual.items() if k != "tables"}),
             "Historical Bronze publication identity differs")
    _require(expected["tables"].keys() == actual["tables"].keys(), "Historical Bronze table set differs")
    for name, table in actual["tables"].items():
        old = expected["tables"][name]
        _require(old["delta_table_id"] == table["delta_table_id"], f"Historical Bronze UUID differs for {name}")
        _require(identity_sha256(old) == identity_sha256(table),
                 f"Historical Bronze version, commit or file fingerprint differs for {name}")


def capture_bronze_identity(spark, config, publication_id: str, manifest_sha256: str) -> dict:
    """Record the identity of a currently trusted synthetic Bronze publication.

    This produces evidence for retention by the caller. It cannot retroactively
    authenticate files that were already replaced before the capture.
    """
    _synthetic(config)
    identity, report = _inspect(config, publication_id, manifest_sha256)
    _frames(spark, identity, report)
    _match(identity, _inspect(config, publication_id, manifest_sha256)[0])
    return identity


@contextmanager
def open_historical_bronze(spark, config, expected: dict):
    """Use a trusted identity; consume the lazy Spark frames inside this block."""
    _synthetic(config)
    with open_pinned_bronze(spark, config, expected) as frames:
        yield frames


@contextmanager
def open_pinned_bronze(spark, config, expected: dict):
    """Consume an identity inside an already authorized execution or reader."""
    _require(isinstance(expected, dict) and type(expected.get("identity_version")) is int
             and expected["identity_version"] == _VERSION and isinstance(expected.get("tables"), dict),
             "Unsupported historical Bronze identity")
    publication_id, manifest_sha = expected.get("publication_id"), expected.get("manifest_sha256")
    actual, report = _inspect(config, publication_id, manifest_sha)
    try:
        _match(expected, actual)
    except (KeyError, TypeError, AttributeError, ValueError) as exc:
        raise SnapshotError("Invalid expected historical Bronze identity") from exc
    yield _frames(spark, actual, report)
    _match(actual, _inspect(config, publication_id, manifest_sha)[0])
