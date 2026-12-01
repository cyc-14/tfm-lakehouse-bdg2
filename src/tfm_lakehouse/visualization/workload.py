"""Read verified Gold once, then render after the owned Spark process closes."""

import json
import os
from pathlib import Path
from time import monotonic

from tfm_lakehouse import resource_supervisor as supervisor, scalability_workspace as workspace
from tfm_lakehouse.gold.reader import read_gold
from tfm_lakehouse.silver import real_silver_boundary as shared
from tfm_lakehouse.silver import real_silver_continuation as silver
from tfm_lakehouse.silver.real_silver_workload import _verify_grant
from tfm_lakehouse.visualization import boundary, datasets, report

_REQUIRE = boundary.require


def _write(directory, name, value, mount):
    with shared.checked_directory(directory, mount) as fd:
        supervisor._write_record(fd, name, value)


def _paths(campaign, fd, config, grant):
    _verify_grant(campaign, fd, config, handler=supervisor._REAL_H08_HANDLER)
    binding = config["real_h08"]
    _REQUIRE(supervisor._digest(grant) == binding["approval_sha256"]
             and shared.destination_identities(grant, grant["mount_id"]) == binding["reservations"],
             "H08 grant or destination changed")
    return {key: Path(path) for key, path in grant["directories"].items()}


def extract(spark, campaign, fd, config, grant):
    started = monotonic()
    paths = _paths(campaign, fd, config, grant)
    mount = grant["mount_id"]
    for path in paths.values():
        path.mkdir(mode=0o700)
    matplotlib_config = Path(grant["matplotlib_config"])
    matplotlib_config.mkdir(mode=0o700)
    os.environ.update(MPLBACKEND="Agg", MPLCONFIGDIR=str(matplotlib_config))
    _write(paths["evidence"], "authorization.json", grant, mount)
    frames = {}
    read_seconds = {}
    for name, identity in grant["gold"].items():
        began = monotonic()
        frame = read_gold(spark, name, publication_id=identity["publication_id"],
                          delta_table_id=identity["delta_table_id"], delta_version=identity["delta_version"])
        _REQUIRE(frame.count() == identity["rows"], f"Gold input cardinality changed for {name}")
        frames[name] = frame
        read_seconds[name] = monotonic() - began
    definitions = datasets.extract(frames, paths["plotting-data"])
    for name, item in definitions.items():
        path = paths["plotting-data"] / f"{name}.csv"
        item.update(path=f"plotting-data/{path.name}", sha256=boundary.digest(path),
                    methodology=grant["methodology"], gold={tab: grant["gold"][tab]
                                                             for tab in item.pop("source_tables")})
    _write(paths["evidence"], "extraction.json", {
        "datasets": definitions, "spark_seconds": monotonic() - started, "gold_read_seconds": read_seconds,
    }, mount)


def _read(path, mount):
    return json.loads(silver._read(path, limit=1024**2, mount=mount))


def render(campaign, fd, config, grant):
    started = monotonic()
    paths = _paths(campaign, fd, config, grant)
    mount = grant["mount_id"]
    evidence = paths["evidence"]
    root = Path(grant["evidence"])
    shutdown = supervisor._read_record(fd, "spark-shutdown.json")
    _REQUIRE(shutdown["gateway_collected"] and shutdown["gateway_exit_code"] == 0,
             "H08 plotting requires a closed Spark gateway")
    from tfm_lakehouse.visualization.figures import render as generate

    extraction = _read(evidence / "extraction.json", mount)
    definitions = extraction["datasets"]
    _REQUIRE(all(boundary.digest(root / item["path"]) == item["sha256"]
                 for item in definitions.values()), "H08 plotting input changed")
    summary = report.summarize(paths["plotting-data"])
    _write(evidence, "analytical-summary.json", summary, mount)
    _REQUIRE(not summary["discrepancies"], "Gold values differ from the H08 reference cross-check")
    figures = report.catalogue(summary)
    begin_figures = monotonic()
    generate(paths["plotting-data"], paths["figures"])
    elapsed_figures = monotonic() - begin_figures
    index_definitions = {name: {"source_tables": list(item["gold"])} for name, item in definitions.items()}
    report.write_portfolio(root, figures, index_definitions, summary)
    for name, item in figures.items():
        item.update(files=[f"figures/{name}.{ext}" for ext in ("png", "svg", "pdf")],
                    sources={table: grant["gold"][table] for key in item["datasets"]
                             for table in definitions[key]["gold"]})
    _write(root, "figuras.json", {
        "publication": grant["gold_publication"], "methodology": grant["methodology"],
        "datasets": definitions, "figures": figures, "dependencies": grant["dependencies"],
        "portfolio": "figures/portafolio.pdf",
    }, mount)
    boundary.verify_gold(mount)
    artifacts = {str(path.relative_to(root)): {"sha256": boundary.digest(path), "bytes": path.stat().st_size}
                 for path in sorted(root.rglob("*")) if path.is_file()}
    _write(evidence, "verification.json", {
        "status": "verified", "spark_seconds": extraction["spark_seconds"], "figure_seconds": elapsed_figures,
        "render_phase_seconds": monotonic() - started, "figures": len(figures), "portfolio_pages": len(figures),
        "image_artifacts": 3 * len(figures) + 1, "csv_datasets": len(definitions), "artifacts": artifacts,
        "unchanged_gold_and_dependencies": True, "spark_gateway_closed_before_plotting": True,
    }, mount)
    supervisor._write_record(fd, "h08-proof.json", {
        "status": "verified", "grant_sha256": supervisor._digest(grant),
        "verification_sha256": boundary.digest(evidence / "verification.json"),
    })


def verify_result(fd, record):
    binding = record["configuration"]["real_h08"]
    proof = supervisor._read_record(fd, "h08-proof.json")
    root = Path(binding["evidence"])
    mount = binding["reservations"]["evidence"][0]
    with shared.checked_directory(root, mount) as reserved:
        _REQUIRE(shared._identity(reserved) == binding["reservations"]["evidence"], "H08 output moved")
    verification_path = root / "evidence/verification.json"
    _REQUIRE(proof["status"] == "verified" and proof["grant_sha256"] == binding["approval_sha256"]
             and proof["verification_sha256"] == boundary.digest(verification_path)
             and proof["grant_sha256"] == boundary.digest(root / "evidence/authorization.json"),
             "H08 terminal evidence differs")
    verification = _read(verification_path, mount)
    _REQUIRE(verification["status"] == "verified" and verification["unchanged_gold_and_dependencies"]
             and verification["spark_gateway_closed_before_plotting"], "H08 terminal checks are incomplete")
    workspace._reject_submounts(root)
    for name, item in verification["artifacts"].items():
        path = Path(name)
        _REQUIRE(not path.is_absolute() and ".." not in path.parts and path.parts, "Invalid H08 artifact path")
        _REQUIRE(boundary.digest(root / path) == item["sha256"], "H08 output changed after export")
    return proof
