"""Private local entry point for the one-shot Gold grant."""

from argparse import ArgumentParser
import os

from tfm_lakehouse import resource_supervisor as supervisor
from tfm_lakehouse import scalability_workspace as workspace
from tfm_lakehouse.gold import boundary
from tfm_lakehouse.silver import real_silver_boundary as shared


def main():
    parser = ArgumentParser()
    commands = parser.add_subparsers(dest='command', required=True)
    commands.add_parser('prepare')
    commands.add_parser('execute').add_argument('--grant-sha256', required=True)
    args = parser.parse_args()
    if args.command == 'prepare':
        boundary.require('TFM_REAL_CONFIG' not in os.environ, 'Unset real configuration before preparing Gold')
        path, digest = boundary.create_authorization()
        print(path)
        print(digest)
        return 0
    record = boundary.launch(args.grant_sha256)
    print(record['status'])
    campaign = workspace.Campaign(workspace.SCALABILITY_ROOT / boundary.RUN, boundary.RUN, boundary.OWNER)
    if boundary.EVIDENCE.is_dir():
        with shared.checked_directory(boundary.EVIDENCE, shared._mount(campaign)) as fd:
            supervisor._write_record(fd, 'supervision.json', record)
    return 0 if record['status'] == 'supervised_success' else 1


if __name__ == '__main__':
    raise SystemExit(main())
