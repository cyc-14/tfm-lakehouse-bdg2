"""Render a new exclusive portfolio from the sealed CSVs of a completed H08 run."""

import os
from pathlib import Path
import re
from time import monotonic

from tfm_lakehouse import resource_supervisor as supervisor, scalability_workspace as workspace
from tfm_lakehouse.silver import real_silver_boundary as shared
from tfm_lakehouse.silver import real_silver_preflight as preflight
from tfm_lakehouse.visualization import boundary, report
from tfm_lakehouse.visualization.workload import _read, _write, verify_result

_REQUIRE = boundary.require


def regenerate(run, revision):
    """Reuse only accepted plot data, and retain the original outputs and proof."""
    started = monotonic()
    _REQUIRE(re.fullmatch(r"v[2-9][0-9]*", revision), "Invalid figure revision identifier")
    campaign = workspace.authorize_campaign(run, boundary.OWNER)
    runtime, original = boundary._scope(campaign)
    mount = shared._mount(campaign)
    operational = runtime / "evidence" / run
    supervision = _read(original / "evidence/supervision.json", mount)
    _REQUIRE(supervision["status"] == "supervised_success" and supervision["evidence_status"] == "confirmed",
             "The original extraction must be confirmed")
    with shared.checked_directory(operational, mount) as fd:
        proof = verify_result(fd, supervision)
    _REQUIRE(proof == supervision["real_h08"], "The original extraction proof differs")
    grant = _read(original / "evidence/authorization.json", mount)
    _REQUIRE(grant["dependencies"] == boundary.dependencies(), "The plotting environment differs")
    extraction = _read(original / "evidence/extraction.json", mount)
    definitions = extraction["datasets"]
    _REQUIRE(all(re.fullmatch(r"[a-z0-9_]+", name) and item["path"] == f"plotting-data/{name}.csv"
                 and boundary.digest(original / item["path"]) == item["sha256"]
                 for name, item in definitions.items()), "H08 plot data differ from the extraction")
    boundary.verify_gold(mount)
    target = original / f"render-{revision}"
    temp = runtime / "temp" / f"render-{revision}"
    for path in (target, temp):
        _REQUIRE(preflight._excluded(path.relative_to(workspace.PROJECT_ROOT))
                 and not os.path.lexists(path), "Figure revision destination is unavailable")
        workspace._reject_submounts(path.parent)
        with shared.checked_directory(path.parent, mount):
            pass
    sources = {f"visualization/{name}.py": boundary.digest(Path(__file__).with_name(f"{name}.py"))
               for name in ("figures", "report", "revision")}
    revision_grant = {
        "stage": "h08-render", "mode": "real", "evidence": str(target), "products": {},
        "run": run, "revision": revision, "mount_id": mount,
        "temporary": str(temp), "spark_local": str(temp), "supervisor_evidence": str(temp),
        "source_verification_sha256": proof["verification_sha256"], "sources": sources,
        "effects": ["read_sealed_plotting_data", "write_new_render_and_isolated_matplotlib_cache"],
    }
    sha = supervisor._digest(revision_grant)
    reservations = shared._reserve_destinations(revision_grant, sha, run, mount,
                                                handler=supervisor._REAL_H08_HANDLER)
    temp.mkdir(mode=0o700)
    shared.protect_writes(campaign, revision_grant, {"reservations": reservations})
    os.environ.update(MPLBACKEND="Agg", MPLCONFIGDIR=str(temp))

    from tfm_lakehouse.visualization.figures import render

    figures = target / "figures"
    evidence = target / "evidence"
    figures.mkdir(mode=0o700)
    evidence.mkdir(mode=0o700)
    _write(evidence, "authorization.json", revision_grant, mount)
    summary = report.summarize(original / "plotting-data")
    _REQUIRE(not summary["discrepancies"], "Gold reference cross-check differs")
    catalogue = report.catalogue(summary)
    begin = monotonic()
    render(original / "plotting-data", figures)
    figure_seconds = monotonic() - begin
    report.write_portfolio(target, catalogue, {name: {"source_tables": list(item["gold"])}
                                               for name, item in definitions.items()}, summary,
                           data_prefix="../plotting-data")
    for name, item in catalogue.items():
        item.update(files=[f"figures/{name}.{ext}" for ext in ("png", "svg", "pdf")],
                    sources={table: grant["gold"][table] for key in item["datasets"]
                             for table in definitions[key]["gold"]})
    _write(target, "figuras.json", {
        "publication": grant["gold_publication"], "methodology": grant["methodology"],
        "datasets": {name: item | {"path": "../" + item["path"]} for name, item in definitions.items()},
        "figures": catalogue, "portfolio": "figures/portafolio.pdf",
        "dependencies": grant["dependencies"], "source_verification_sha256": proof["verification_sha256"],
        "revision": revision,
    }, mount)
    boundary.verify_gold(mount)
    with shared.checked_directory(operational, mount) as fd:
        _REQUIRE(verify_result(fd, supervision) == proof, "Original portfolio changed")
    files = {str(path.relative_to(target)): {"sha256": boundary.digest(path), "bytes": path.stat().st_size}
             for path in sorted(target.rglob("*")) if path.is_file()}
    _write(evidence, "verification.json", {
        "status": "verified", "figure_seconds": figure_seconds, "elapsed_seconds": monotonic() - started,
        "artifacts": files, "unchanged_gold_and_dependencies": True, "unchanged_original_portfolio": True,
    }, mount)
    return target
