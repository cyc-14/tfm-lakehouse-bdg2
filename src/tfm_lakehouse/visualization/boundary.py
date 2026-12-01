"""Authorize one read-only Gold extraction and local figure portfolio."""

from contextvars import ContextVar
from importlib.metadata import version
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys

from tfm_lakehouse import resource_supervisor as supervisor, scalability_workspace as workspace
from tfm_lakehouse.gold import boundary as gold_boundary
from tfm_lakehouse.silver import real_silver_boundary as shared
from tfm_lakehouse.silver import real_silver_continuation as silver
from tfm_lakehouse.silver import real_silver_preflight as preflight
from tfm_lakehouse.silver.silver_synthetic_publication import _open_regular
from tfm_lakehouse.silver.weather_integrity import weather_tree_fingerprint
from tfm_lakehouse.visualization.datasets import INPUTS, PUBLICATION

OWNER = "analytical-figures"
GRANT = "h08-execution.json"
EVIDENCE = workspace.PROJECT_ROOT / "data/checks/real-h08"
INVENTORY_SHA = "1b47a97dcefe46923f1ca4ad232f51553e36a24cf62a1631987a16248c0a74d3"
H07_COMMIT = "d9d8c9914e5890f5be952a56de1241c36f2e73c9"
PACKAGES = ("seaborn", "matplotlib", "pandas", "numpy", "pyspark", "delta-spark", "pillow")
_ACTIVE = ContextVar("h08_parent_grant", default=None)
require = shared._require


def digest(path):
    with _open_regular(path, os.O_RDONLY) as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def dependencies():
    return {"python": sys.version.split()[0], **{name: version(name) for name in PACKAGES}}


def _scope(campaign):
    root = workspace._lexical_root(campaign.root)
    run = campaign.campaign_id
    require(root.name == run and run.startswith("h08-") and campaign.owner_id == OWNER,
            "Unexpected H08 campaign")
    return root, EVIDENCE / run


def _gold(mount):
    inventory = silver._read(gold_boundary.EVIDENCE / "SHA256SUMS", mount=mount)
    require(hashlib.sha256(inventory).hexdigest() == INVENTORY_SHA, "H07 inventory SHA-256 differs")
    pins = dict((path, sha) for sha, path in (line.split("  ", 1) for line in inventory.decode().splitlines()))

    def retained(name):
        path = gold_boundary.EVIDENCE / name
        raw = silver._read(path, 1024**2, mount=mount)
        require(hashlib.sha256(raw).hexdigest() == pins[str(path.relative_to(workspace.PROJECT_ROOT))],
                f"Accepted H07 {name} differs")
        return json.loads(raw)

    manifest = retained("publication-manifest.json")
    supervision = retained("supervision.json")
    accepted = retained("authorization.json")
    require(manifest["status"] == "reconciled" and manifest["silver_and_bronze_unchanged"]
            and manifest["methodology"] == gold_boundary.METHODOLOGY
            and supervision["status"] == "supervised_success" and supervision["evidence_status"] == "confirmed"
            and set(manifest["products"]) == set(INPUTS), "Verified Gold publication is incomplete")
    for name, (uuid, rows) in INPUTS.items():
        item = manifest["products"][name]
        require(item["publication_id"] == f"{PUBLICATION}/{name}" and item["delta_table_id"] == uuid
                and item["delta_version"] == 0 and item["rows"] == rows
                and Path(item["path"]) == gold_boundary.OUTPUT / name / "table"
                and item["status"] == "reconciled", f"H08 Gold input {name} differs")
    return pins, manifest, supervision, accepted


def verify_gold(mount):
    """Check current data fingerprints and historical source bytes without reopening H07 execution."""
    pins, manifest, _, accepted = _gold(mount)
    for name, expected in pins.items():
        supervisor._check_io()
        path = Path(name)
        if path.parts[0] == "data":
            current = workspace.PROJECT_ROOT / path
            with shared.checked_directory(current.parent, mount):
                require(digest(current) == expected, f"Retained H07 evidence changed: {name}")
        else:
            content = subprocess.check_output(
                ["git", "--no-optional-locks", "show", f"{H07_COMMIT}:{path.as_posix()}"],
                cwd=workspace.PROJECT_ROOT, env=dict(os.environ, GIT_OPTIONAL_LOCKS="0"),
            )
            require(hashlib.sha256(content).hexdigest() == expected, f"Historical H07 source differs: {name}")
    for item in manifest["products"].values():
        path = Path(item["path"])
        workspace._reject_submounts(path)
        with shared.checked_directory(path, mount):
            require(weather_tree_fingerprint(path) == item["physical_tree_sha256"], "H07 physical tree differs")
    request, _, _, _, _ = silver._electrical(mount)
    require(accepted["bronze"]["bronze_run_id"] == request.bronze_run_id, "H07 Bronze binding differs")
    gold_boundary.verify_inputs(request, accepted | {"mount_id": mount})


def authorization(campaign):
    root, output = _scope(campaign)
    mount = shared._mount(campaign)
    _, manifest, source_supervision, _ = _gold(mount)
    with shared.checked_directory(output.parent, mount):
        workspace._reject_submounts(output.parent)
    for path in (EVIDENCE, output):
        require(preflight._excluded(path.relative_to(workspace.PROJECT_ROOT)), "H08 destination is not excluded")
    from tfm_lakehouse.resource_spark import spark_profile

    profile = spark_profile(root, root.name)
    require(profile["jars_sha256"] == source_supervision["configuration"]["spark"]["jars_sha256"],
            "H08 offline jars differ from H07")
    return {
        "authorization": "execute_h08_once", "stage": "h08", "mode": "real",
        "run": root.name, "owner_id": OWNER, "handler": supervisor._REAL_H08_HANDLER,
        "executable": supervisor._interpreter(), "module": supervisor._CHILD_MODULE,
        "methodology": manifest["methodology"], "gold_publication": PUBLICATION,
        "h07_inventory_sha256": INVENTORY_SHA, "h07_source_commit": H07_COMMIT,
        "gold": {name: {key: item[key] for key in ("publication_id", "delta_table_id", "delta_version", "rows",
                                                   "physical_tree_sha256", "commit_sha256", "path")}
                 for name, item in manifest["products"].items()},
        "root": str(root), "mount_id": mount, "evidence": str(output), "products": {},
        "directories": {key: str(output / key) for key in ("figures", "plotting-data", "evidence")},
        "supervisor_evidence": str(root / "evidence" / root.name),
        "temporary": str(root / "temp"), "spark_local": str(root / "spark-local"),
        "spark_conf": str(root / "spark-conf"), "basetemp": str(root / "temp" / ("pytest-" + root.name)),
        "matplotlib_config": str(root / "temp" / "matplotlib"),
        "runtime_sha256": supervisor._digest(shared.runtime_inventory(campaign)),
        "spark_profile_sha256": supervisor._digest(profile), "dependencies": dependencies(),
        "effects": ["read_exact_gold_and_attest_retained_inputs", "write_new_figures_data_and_evidence",
                    "write_isolated_spark_matplotlib_and_supervisor_files"],
    }


def _load(campaign, sha):
    require(isinstance(sha, str) and preflight._SHA.fullmatch(sha), "An exact H08 grant SHA-256 is required")
    root, _ = _scope(campaign)
    raw = silver._read(root / "spark-conf" / GRANT, limit=64 * 1024, mount=shared._mount(campaign))
    require(hashlib.sha256(raw).hexdigest() == sha, "H08 grant fingerprint differs")
    actual = authorization(campaign)
    require(raw == supervisor._encode(actual), "H08 runtime, inputs or effective path differs from grant")
    return actual


def configure(campaign, basetemp, run, parameters, reservations):
    sha = parameters.approval_sha256
    require(reservations is not None or _ACTIVE.get() == sha, "Explicit H08 activation is required")
    grant = _load(campaign, sha)
    require(grant["basetemp"] == str(basetemp) and grant["run"] == run, "H08 run or temporary path differs")
    if reservations is not None:
        require(shared.destination_identities(grant, grant["mount_id"]) == reservations, "H08 output moved")
    return {"mode": "real", "stage": "h08", "approval_sha256": sha,
            "products": {}, "evidence": grant["evidence"], "reservations": reservations}


def reserve(campaign, binding, run):
    sha = binding["approval_sha256"]
    grant = _load(campaign, sha)
    require(grant["evidence"] == binding["evidence"] and run == grant["run"], "H08 reservation differs")
    return shared._reserve_destinations(grant, sha, run, grant["mount_id"], handler=supervisor._REAL_H08_HANDLER)


def prepare(campaign, fd, config):
    from tfm_lakehouse.silver.real_silver_workload import _verify_grant

    _verify_grant(campaign, fd, config, handler=supervisor._REAL_H08_HANDLER)
    binding = config["real_h08"]
    grant = _load(campaign, binding["approval_sha256"])
    require(supervisor._digest(config["spark"]) == grant["spark_profile_sha256"], "H08 Spark profile differs")
    verify_gold(grant["mount_id"])
    shared.protect_writes(campaign, grant, binding)
    return grant


def create_authorization(run):
    require("TFM_REAL_CONFIG" not in os.environ and run.startswith("h08-"), "Invalid H08 preparation")
    workspace._id(run)
    with shared.linux._absolute_directory(workspace.PROJECT_ROOT) as fd:
        mount = shared.linux._mount_id(fd)
    verify_gold(mount)
    require(preflight._excluded(EVIDENCE.relative_to(workspace.PROJECT_ROOT)), "H08 root is not excluded")
    with shared.checked_directory(EVIDENCE.parent, mount) as parent:
        try:
            os.mkdir(EVIDENCE.name, mode=0o700, dir_fd=parent)
            os.fsync(parent)
        except FileExistsError:
            pass
    with shared.checked_directory(EVIDENCE, mount):
        require(not os.path.lexists(EVIDENCE / run), "H08 destination already exists")
    campaign = workspace.reserve_campaign(run, OWNER)
    jars = campaign.root / "ivy" / "jars"
    jars.mkdir(mode=0o700)
    source = workspace.SCALABILITY_ROOT / PUBLICATION / "ivy" / "jars"
    with shared.checked_directory(source, mount):
        for name in workspace.CAMPAIGN_JARS:
            with (source / name).open("rb") as src, (jars / name).open("xb") as dst:
                shutil.copyfileobj(src, dst)
    grant = authorization(campaign)
    with shared.checked_directory(campaign.root / "spark-conf", mount) as fd:
        supervisor._write_record(fd, GRANT, grant)
    return campaign.root / "spark-conf" / GRANT, supervisor._digest(grant)


def launch(run, sha):
    workspace._id(run)
    root = workspace.SCALABILITY_ROOT / run
    expected = str(root / "spark-conf" / GRANT)
    require(os.environ.get("TFM_REAL_CONFIG") == expected, "TFM_REAL_CONFIG must name the exact H08 grant")
    del os.environ["TFM_REAL_CONFIG"]
    token = _ACTIVE.set(sha)
    try:
        campaign = workspace.authorize_campaign(run, OWNER)
        grant = _load(campaign, sha)
        verify_gold(grant["mount_id"])
        return supervisor.launch_supervised_workload(
            campaign, Path(grant["basetemp"]), run, handler=supervisor._REAL_H08_HANDLER,
            parameters=supervisor.RealH08Parameters(sha),
        )
    finally:
        _ACTIVE.reset(token)
        os.environ["TFM_REAL_CONFIG"] = expected
