"""Read retained synthetic context and weather through a separate historical identity."""

from contextlib import ExitStack, contextmanager
from pathlib import Path

from tfm_lakehouse.ingestion.historical_snapshot import identity_sha256, open_historical_bronze
from tfm_lakehouse.silver import contextual_identity, contextual_reader, weather_reader
from tfm_lakehouse.silver import contextual_publication, weather_capture, weather_publication
from tfm_lakehouse.silver import silver_iqr_publication as iqr
from tfm_lakehouse.silver.weather_integrity import weather_tree_fingerprint

_CONTRACT = 1


def compare_timezone_resources(recorded: list[dict] | None) -> dict:
    """Compare effective TZif resources in this process, without changing stored labels."""
    if not recorded:
        return {"status": "historical_environment_unavailable", "differences": []}
    differences = []
    for expected in recorded:
        label = expected["timezone"]
        status, resource, digest = contextual_identity._controlled_zone(label)
        current = {"timezone": label, "status": status, "resource": resource, "sha256": digest}
        if identity_sha256(current) != identity_sha256(expected):
            differences.append({"timezone": label, "historical": expected, "current": current})
    return {"status": "drift" if differences else "matched_recorded_resources", "differences": differences}


@contextmanager
def _locks(config, workspace, kind, publication_id):
    iqr._identifier(publication_id)
    iqr._require(kind in ("contextual", "weather"), "Unknown historical publication kind")
    root = contextual_publication._workspace(workspace, config)
    with ExitStack() as stack:
        if kind == "weather":
            _, weather = weather_publication._namespace(root, config)
            _, captured = weather_capture._namespace(root, config)
            stack.enter_context(weather_reader._read_lock(weather))
            stack.enter_context(weather_reader._read_lock(captured))
        stack.enter_context(contextual_reader._read_lock(root))
        yield root


def _same(left, right, message):
    iqr._require(identity_sha256(left) == identity_sha256(right), message)


def _records(folder, physical_sha):
    wanted = {"intent.json", "table", "completed.json"}
    iqr._require({entry.name for entry in folder.iterdir()} == wanted, "Historical publication is incomplete")
    intent = iqr._read(folder / "intent.json")
    marker = iqr._read(folder / "completed.json")
    iqr._require(weather_tree_fingerprint(folder) == physical_sha, "Historical publication changed during read")
    return intent, marker


def _bronze_binding(parent, bronze):
    iqr._require(parent.get("source_run_id") == bronze["publication_id"]
                 and parent.get("manifest_sha256") == bronze["manifest_sha256"],
                 "Historical Silver parent refers to a different Bronze publication")
    refs = [
        {"name": name, "table_path": table["table_path"], "delta_version": table["delta_version"],
         "source_sha256": table["commit_metadata"]["source_sha256"]}
        for name, table in sorted(bronze["tables"].items())
    ]
    _same(parent.get("source_tables"), refs, "Historical Silver parent Bronze table identities differ")


def _graph(root, kind, publication_id, bronze):
    artifacts = {}

    def add(role, namespace, name):
        iqr._identifier(name)
        folder = root / namespace / name
        before = weather_tree_fingerprint(folder)
        intent, marker = _records(folder, before)
        artifacts[role] = {"id": name, "tree_sha256": before, "delta_table_id": marker["delta_table_id"],
                           "delta_version": marker["delta_version"]}
        iqr._require(bool(marker["delta_table_id"]) and type(marker["delta_version"]) is int
                     and marker["delta_version"] == 0, "Historical Silver commit identity differs")
        return folder / "table", intent, marker

    if kind == "weather":
        target, target_intent, target_marker = add("weather", "weather-publications", publication_id)
        _same(target_marker.get("intent"), target_intent, "Historical weather marker differs")
        iqr._require(target_intent.get("publication_id") == publication_id, "Historical weather publication ID differs")
        _, capture_intent, capture_marker = add("weather_capture", "weather-captures", target_intent["capture_id"])
        _same(capture_marker.get("intent"), capture_intent, "Historical weather capture intent differs")
        _same(target_intent.get("capture"), capture_marker, "Historical weather capture parent differs")
        iqr._require(target_intent.get("capture_folder_sha256") == artifacts["weather_capture"]["tree_sha256"]
                     and target_intent.get("owner_id") == capture_intent.get("owner_id")
                     and target_intent["capture_id"] == capture_intent.get("capture_id"),
                     "Historical weather capture identity differs")
        weather = capture_intent["weather_identity"]
        observed = bronze["tables"]["weather"]
        iqr._require(weather.get("bronze_run_id") == bronze["publication_id"]
                     and weather.get("manifest_sha256") == bronze["manifest_sha256"]
                     and weather.get("publication_id") == publication_id
                     and weather.get("weather_table_path") == observed["table_path"]
                     and weather.get("weather_delta_version") == observed["delta_version"]
                     and weather.get("weather_source_sha256") == observed["commit_metadata"]["source_sha256"],
                     "Historical weather Bronze parent differs")
        contextual_id = weather["contextual_publication_id"]
    else:
        contextual_id = publication_id

    context_path, context_intent, context_marker = add("contextual", "contextual-publications", contextual_id)
    _same(context_marker.get("intent"), context_intent, "Historical contextual marker differs")
    iqr._require(context_intent.get("publication_id") == contextual_id and context_marker.get("status") == "passed",
                 "Historical contextual publication identity differs")
    metadata = bronze["tables"]["metadata"]
    iqr._require(context_intent.get("bronze_run_id") == bronze["publication_id"]
                 and context_intent.get("manifest_sha256") == bronze["manifest_sha256"]
                 and context_intent.get("metadata_version") == metadata["delta_version"]
                 and context_intent.get("metadata_source_sha256") == metadata["commit_metadata"]["source_sha256"],
                 "Historical contextual Bronze parent differs")
    parent = context_intent["silver"]
    _bronze_binding(parent, bronze)
    _, electrical_intent, electrical = add("electrical", "silver-publications", parent["publication_id"])
    _same({key: parent.get(key) for key in electrical}, electrical, "Historical electrical Silver parent differs")
    iqr._require(electrical.get("status") == "passed"
                 and electrical_intent.get("publication_id") == parent["publication_id"]
                 and artifacts["electrical"]["tree_sha256"] == parent.get("files_sha256"),
                 "Historical electrical Silver publication differs")
    if kind == "weather":
        _same(weather.get("contextual"), context_marker, "Historical weather contextual parent differs")
        _same(weather.get("silver"), parent, "Historical weather electrical parent differs")
    else:
        target, target_intent, target_marker = context_path, context_intent, context_marker

    identity = {"identity_version": _CONTRACT, "kind": kind, "publication_id": publication_id,
                "bronze": bronze, "products": artifacts, "timezone_evidence": context_intent["timezone_evidence"]}
    return identity, target, target_intent, target_marker, context_marker["output_rows"]


def _inspect(*args):
    try:
        return _graph(*args)
    except (OSError, KeyError, TypeError, AttributeError, ValueError) as exc:
        raise iqr.IQRPublicationError("Required historical publication dependency is unavailable or invalid") from exc


def capture_synthetic_publication_identity(spark, config, kind, publication_id, workspace: Path, bronze: dict):
    """Issue a read identity while the legacy publication still fully reconciles."""
    with open_historical_bronze(spark, config, bronze), _locks(config, workspace, kind, publication_id) as root:
        before, _, _, marker, count = _inspect(root, kind, publication_id, bronze)
        read = (contextual_reader.read_synthetic_contextual if kind == "contextual"
                else weather_reader.read_synthetic_weather)
        actual, frame = read(spark, config, publication_id, root)
        _same(actual, marker, "Historical publication differs from reconciled evidence")
        iqr._require(frame.count() == count, "Historical publication row count differs")
        _same(_inspect(root, kind, publication_id, bronze)[0], before, "Historical publication changed during capture")
        return before


@contextmanager
def open_historical_synthetic_publication(spark, config, workspace: Path, expected: dict, expected_sha256: str):
    """Read immutable Silver without recomputing enrichment; consume data in the block."""
    iqr._require(isinstance(expected, dict) and type(expected.get("identity_version")) is int
                 and expected["identity_version"] == _CONTRACT and expected.get("kind") in ("contextual", "weather")
                 and isinstance(expected.get("publication_id"), str) and isinstance(expected.get("bronze"), dict)
                 and identity_sha256(expected) == expected_sha256,
                 "Historical Silver identity or SHA-256 differs")
    kind, publication_id, bronze = expected["kind"], expected["publication_id"], expected["bronze"]
    with open_historical_bronze(spark, config, bronze), _locks(config, workspace, kind, publication_id) as root:
        actual, table, intent, marker, count = _inspect(root, kind, publication_id, bronze)
        iqr._require(identity_sha256(actual) == expected_sha256,
                     "Historical Silver publication or retained dependency differs")
        commit = weather_capture._commit(spark, table, intent)
        _same({key: marker.get(key) for key in commit}, commit, "Historical Silver commit differs")
        frame = spark.read.format("delta").option("versionAsOf", 0).load(str(table))
        field = "schema" if kind == "contextual" else "physical_schema"
        _same(frame.schema.jsonValue(), marker[field], "Historical Silver schema differs")
        iqr._require(frame.count() == count, "Historical Silver row count differs")
        yield marker, frame
        iqr._require(identity_sha256(_inspect(root, kind, publication_id, bronze)[0]) == expected_sha256,
                     "Historical Silver changed during use")
