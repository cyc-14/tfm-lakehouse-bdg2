"""Local command for a new authorized H08 portfolio."""

from argparse import ArgumentParser

from tfm_lakehouse import resource_supervisor as supervisor, scalability_workspace as workspace
from tfm_lakehouse.silver import real_silver_boundary as shared
from tfm_lakehouse.visualization import boundary


def main():
    parser = ArgumentParser()
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("prepare", "execute"):
        command = commands.add_parser(name)
        command.add_argument("--run", required=True)
        if name == "execute":
            command.add_argument("--grant-sha256", required=True)
    revision = commands.add_parser("render")
    revision.add_argument("--run", required=True)
    revision.add_argument("--revision", required=True)
    accepted = commands.add_parser("from-execution")
    accepted.add_argument("--execution-id", required=True)
    accepted.add_argument("--manifest-sha256", required=True)
    accepted.add_argument("--run", required=True)
    args = parser.parse_args()
    if args.command == "from-execution":
        from tfm_lakehouse.visualization.workload import render_execution

        print(render_execution(args.execution_id, args.manifest_sha256, args.run))
        return 0
    if args.command == "render":
        from tfm_lakehouse.visualization.revision import regenerate

        print(regenerate(args.run, args.revision))
        return 0
    if args.command == "prepare":
        path, digest = boundary.create_authorization(args.run)
        print(path)
        print(digest)
        return 0
    record = boundary.launch(args.run, args.grant_sha256)
    print(record["status"])
    campaign = workspace.Campaign(workspace.SCALABILITY_ROOT / args.run, args.run, boundary.OWNER)
    output = boundary.EVIDENCE / args.run
    location = output / "evidence" if (output / "evidence").is_dir() else output
    with shared.checked_directory(location, shared._mount(campaign)) as fd:
        supervisor._write_record(fd, "supervision.json", record)
    return 0 if record["status"] == "supervised_success" else 1


if __name__ == "__main__":
    raise SystemExit(main())
