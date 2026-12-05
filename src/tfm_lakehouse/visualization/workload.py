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


def extract_execution(spark, execution_id, manifest_sha256, output):
    """Materialize the plotting inputs while the accepted Gold selection is verified."""
    from tfm_lakehouse import execution_manifest as manifest, execution_publication as execution
    from tfm_lakehouse.gold.analytics import METHODOLOGY

    with execution.open_execution(spark, execution_id, execution_id, manifest_sha256, profile='real',
                                  roles=manifest.REAL_GOLD) as (accepted, frames):
        definitions = datasets.extract(frames, output)
        for name, item in definitions.items():
            path = output / f'{name}.csv'
            item.update(path=f'plotting-data/{path.name}', sha256=boundary.digest(path), methodology=METHODOLOGY,
                        gold={role: accepted['products'][role] for role in item.pop('source_tables')})
    return definitions


def extract_worker(request_path, group):
    """Extract read-only Gold inputs inside the common local user service."""
    from tfm_lakehouse import execution_manifest as manifest, local_execution as local
    from tfm_lakehouse import resource_linux as linux, resource_spark

    request, request_sha = manifest.read_record(Path(request_path))
    campaign, invocation = local.worker_campaign(request, group)
    root = campaign.root
    plots = root / 'portfolio/plotting-data'
    scratch = root / 'evidence/visualization-workload'
    with linux.campaign_directory(root) as fd:
        shared.restrict_writes([plots, scratch, root / 'temp', root / 'spark-local'], linux._mount_id(fd))
    profile = resource_spark.spark_profile(root, scratch.name)
    _REQUIRE(profile == request['spark'], 'Visualization Spark artifacts differ')
    os.environ['SPARK_LOCAL_IP'] = '127.0.0.1'
    selected = request['selection']
    with resource_spark.execution_session(campaign, profile, 'tfm-local-visualization') as spark:
        definitions = extract_execution(spark, selected['execution_id'], selected['manifest_sha256'], plots)
    with supervisor._directory(scratch) as fd:
        supervisor._write_record(fd, 'extraction.json', {
            'request_sha256': request_sha, 'invocation_id': invocation, 'cgroup': group,
            'gateway_exit_code': 0, 'datasets': definitions,
        })


def render_execution(execution_id, manifest_sha256, run_id):
    """Run verified extraction in the local service, then render the existing portfolio."""
    from time import monotonic_ns

    from tfm_lakehouse import execution_manifest as manifest, execution_publication as execution
    from tfm_lakehouse import local_execution as local, resource_spark
    from tfm_lakehouse.gold.analytics import METHODOLOGY
    from tfm_lakehouse.silver.silver_synthetic_publication import _exclusive_json

    started = monotonic_ns()
    source, _, accepted = execution._select(execution_id, execution_id, manifest_sha256, profile='real')
    source_evidence = source / 'evidence' / execution._RUN
    accepted_request, request_sha = manifest.read_record(source_evidence / local._REQUEST)
    source_safety, safety_sha = manifest.read_record(source_evidence / local._SAFETY)
    _REQUIRE(source_safety['request_sha256'] == request_sha
             and accepted['acceptance']['operational_safety']['proof_sha256'] == safety_sha,
             'Accepted Gold execution resources or request changed')
    memory_max = local._request_memory(accepted_request)
    campaign = workspace.reserve_campaign(run_id, run_id, profile='real')
    root = campaign.root
    result = root / 'portfolio'
    plots, figures = result / 'plotting-data', result / 'figures'
    jars, evidence = root / 'ivy/jars', root / 'evidence/visualization'
    scratch = root / 'evidence/visualization-workload'
    for folder in (jars, evidence, scratch, result, plots, figures):
        folder.mkdir(mode=0o700)
    for name in workspace.CAMPAIGN_JARS:
        local._copy_input(source / 'ivy' / 'jars' / name, jars / name, accepted_request['spark']['jars_sha256'][name],
                          resource_spark._digest_jar)
    request = {'policy': manifest.REAL_POLICY, 'root': str(root), 'execution_id': run_id, 'owner_id': run_id,
               'execution': {'approval_sha256': accepted_request['execution']['approval_sha256'],
                             'memory_max': memory_max},
               'selection': {'execution_id': execution_id, 'manifest_sha256': manifest_sha256},
               'spark': resource_spark.spark_profile(root, scratch.name)}
    request_path = evidence / 'request.json'
    with supervisor._directory(evidence) as fd:
        supervisor._write_record(fd, request_path.name, request)
        command = local.worker_command(root, request_path, __name__, 'extract_worker')
        try:
            safety = local._managed(root, command, started, policy_id=manifest.REAL_POLICY, memory_max=memory_max)
            local._verify_observations(safety, memory_max)
            supervisor._write_record(fd, 'local-safety.json', safety)
        except Exception as error:
            supervisor._write_record(fd, 'failure.json', {'type': type(error).__name__, 'message': str(error),
                                                          'notes': getattr(error, '__notes__', [])})
            raise
    extraction, extraction_sha = manifest.read_record(scratch / 'extraction.json')
    _REQUIRE(extraction['request_sha256'] == supervisor._digest(request)
             and extraction['invocation_id'] == safety['manager']['InvocationID']
             and extraction['cgroup'] == safety['cgroup'] and extraction['gateway_exit_code'] == 0,
             'Visualization extraction or Spark shutdown evidence differs')
    definitions = extraction['datasets']
    _REQUIRE(all(boundary.digest(result / item['path']) == item['sha256'] for item in definitions.values()),
             'Visualization plotting inputs changed')

    os.environ.update(MPLBACKEND='Agg', MPLCONFIGDIR=str(root / 'temp'))
    from tfm_lakehouse.visualization.figures import render as generate

    summary = report.summarize(plots)
    _exclusive_json(evidence / 'analytical-summary.json', summary)
    _REQUIRE(not summary['discrepancies'], 'Gold values differ from the analytical reference')
    catalogue = report.catalogue(summary)
    generate(plots, figures)
    report.write_portfolio(result, catalogue, {name: {'source_tables': list(item['gold'])}
                                               for name, item in definitions.items()}, summary, publication=execution_id)
    for name, item in catalogue.items():
        item.update(files=[f'figures/{name}.{ext}' for ext in ('png', 'svg', 'pdf')],
                    sources={role: definitions[key]['gold'][role] for key in item['datasets']
                             for role in definitions[key]['gold']})
    execution._select(execution_id, execution_id, manifest_sha256, profile='real')
    _exclusive_json(result / 'figuras.json', {
        'publication': execution_id, 'manifest_sha256': manifest_sha256, 'methodology': METHODOLOGY,
        'datasets': definitions, 'figures': catalogue, 'portfolio': 'figures/portafolio.pdf',
    })
    artifacts = {str(path.relative_to(result)): {'sha256': boundary.digest(path), 'bytes': path.stat().st_size}
                 for path in sorted(result.rglob('*')) if path.is_file()}
    _exclusive_json(evidence / 'verification.json', {
        'status': 'verified', 'selection': request['selection'], 'extraction_sha256': extraction_sha,
        'local_safety_sha256': supervisor._digest(safety), 'artifacts': artifacts,
        'unchanged_gold_and_dependencies': True, 'spark_gateway_closed_before_plotting': True,
    })
    return result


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
