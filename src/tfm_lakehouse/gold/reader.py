"""Read an explicitly identified, supervised Gold publication."""

from pathlib import Path

from tfm_lakehouse import resource_supervisor as supervisor
from tfm_lakehouse.gold import boundary
from tfm_lakehouse.gold.workload import _read_json
from tfm_lakehouse.silver import real_silver_boundary as shared
from tfm_lakehouse.silver import real_silver_integrated as integrated
from tfm_lakehouse.silver import weather_capture
from tfm_lakehouse.silver.weather_integrity import weather_tree_fingerprint


def read_gold(spark, name: str, *, publication_id: str, delta_table_id: str, delta_version: int):
    """Read the exact verified Delta snapshot, requiring the caller's full identity."""
    require = boundary.require
    require(isinstance(name, str) and name in boundary.TABLES
            and publication_id == f'{boundary.RUN}/{name}'
            and type(delta_version) is int and delta_version == 0,
            'Unknown Gold publication or version')
    with shared.linux._absolute_directory(boundary.EVIDENCE) as fd:
        mount = shared.linux._mount_id(fd)
    evidence = _read_json(boundary.EVIDENCE / 'supervision.json', mount, limit=1024**2)
    require(evidence['status'] == 'supervised_success' and evidence['evidence_status'] == 'confirmed',
            'Gold supervision was not confirmed')
    path = boundary.EVIDENCE / 'publication-manifest.json'
    require(integrated._evidence_hash(path) == evidence['real_gold']['files'][path.name],
            'Gold manifest fingerprint differs')
    manifest = _read_json(path, mount)
    identity = manifest['products'][name]
    root = Path(identity['path'])
    require(root == boundary.OUTPUT / name / 'table'
            and identity['delta_table_id'] == delta_table_id and identity['delta_version'] == delta_version
            and identity['status'] == 'reconciled', 'Gold snapshot differs from the requested identity')
    intent = _read_json(root.parent / 'intent.json', mount)
    require(supervisor._digest(intent) == identity['intent_sha256']
            and weather_tree_fingerprint(root) == identity['physical_tree_sha256'],
            'Gold snapshot fingerprint differs')
    commit = weather_capture._commit(spark, root, intent)
    require(all(identity[key] == value for key, value in commit.items()), 'Gold Delta commit differs')
    frame = spark.read.format('delta').option('versionAsOf', delta_version).load(str(root))
    require(frame.schema.jsonValue() == identity['schema'], 'Gold historical schema differs')
    return frame
