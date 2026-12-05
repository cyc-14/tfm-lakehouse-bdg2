"""TOML configuration with paths relative to the file, never the working directory."""
from dataclasses import dataclass
from hashlib import sha256
import os
from pathlib import Path
import stat
import tomllib
from typing import Iterable


class ConfigurationError(ValueError):
    pass


def project_protected_roots() -> tuple[Path, ...]:
    """Discover this checkout independently of the caller's working directory."""
    for root in Path(__file__).resolve().parents:
        manifest = root / "pyproject.toml"
        try:
            with manifest.open("rb") as handle:
                project = tomllib.load(handle)
        except FileNotFoundError:
            continue
        except (OSError, ValueError) as exc:
            raise ConfigurationError("Cannot inspect the project manifest") from exc
        if project.get("project", {}).get("name") == "tfm-lakehouse":
            return tuple(root / "data" / name for name in ("raw", "lakehouse", "checks"))
    return ()


def _canonical_directory(path: Path) -> Path:
    # Inspect lexical ancestors first: resolve() alone hides dangling aliases.
    absolute = path.expanduser().absolute()
    for component in reversed((absolute, *absolute.parents)):
        try:
            info = component.lstat()
        except FileNotFoundError:
            continue
        if stat.S_ISLNK(info.st_mode):
            info = component.stat()
        if not stat.S_ISDIR(info.st_mode):
            raise ConfigurationError("An Ivy path component is not a directory")
    return absolute.resolve()


def validate_ivy_directory(
    path: Path | None, *, protected_roots: Iterable[Path] = (),
) -> Path:
    """Validate without writes; reject aliases within Ivy's writable subtrees."""
    try:
        roots = (*project_protected_roots(), *protected_roots)
        if not roots:
            raise ConfigurationError("Declare protected_roots outside an identifiable checkout")
        candidate = _canonical_directory(path if path is not None else Path.home() / ".ivy2")
        for root in roots:
            protected = _canonical_directory(root)
            if candidate.is_relative_to(protected) or protected.is_relative_to(candidate):
                raise ConfigurationError("Ivy cache overlaps a protected directory")
        pending = [candidate / "cache", candidate / "jars"]
        while pending:
            directory = pending.pop()
            try:
                info = directory.lstat()
            except FileNotFoundError:
                continue
            if not stat.S_ISDIR(info.st_mode):
                raise ConfigurationError("Ivy cache/jars must be directories without links")
            with os.scandir(directory) as entries:
                for entry in entries:
                    info = entry.stat(follow_symlinks=False)
                    if stat.S_ISLNK(info.st_mode):
                        raise ConfigurationError("Links inside Ivy cache/jars are unsupported")
                    if stat.S_ISDIR(info.st_mode):
                        pending.append(Path(entry.path))
                    elif not stat.S_ISREG(info.st_mode):
                        raise ConfigurationError("Unsupported entry inside Ivy cache/jars")
        return candidate
    except (OSError, RuntimeError, ValueError) as exc:
        if isinstance(exc, ConfigurationError):
            raise
        raise ConfigurationError("Cannot safely inspect the Ivy cache path") from exc


@dataclass(frozen=True)
class BronzeConfig:
    raw_root: Path
    lakehouse_root: Path
    electricity: Path
    metadata: Path
    data_kind: str
    dataset_reference: str
    master: str = "local[2]"
    ivy_dir: Path | None = None
    weather: Path | None = None

    @property
    def namespace(self) -> Path:
        return self.lakehouse_root / self.data_kind

    @property
    def sources(self) -> dict[str, Path]:
        sources = {"electricity": self.electricity, "metadata": self.metadata}
        if self.weather is not None:
            sources["weather"] = self.weather
        return sources

    def table_path(self, name: str) -> Path:
        if name not in self.sources:
            raise ConfigurationError(f"Fuente no configurada: {name}")
        return self.namespace / "bronze" / name

    def validate(self) -> None:
        if self.data_kind not in {"real", "synthetic"}:
            raise ConfigurationError("dataset.kind debe ser real o synthetic.")
        if not self.dataset_reference.strip():
            raise ConfigurationError("Falta dataset.reference (versión/procedencia declarada).")
        raw, output = self.raw_root.resolve(), self.lakehouse_root.resolve()
        if raw == output or raw in output.parents or output in raw.parents:
            raise ConfigurationError("raw_root y lakehouse_root deben estar separados.")
        namespace = output / self.data_kind
        # Canonical destinations prevent aliases between tables and real/synthetic namespaces.
        for relative in (Path("."), Path("_runs"), Path("_ingestion.lock"), Path("bronze"),
                         *(Path("bronze") / name for name in self.sources)):
            if (self.namespace / relative).resolve() != namespace / relative:
                raise ConfigurationError(
                    "Un destino enlazado cambia la ubicación del namespace o de una tabla."
                )
        resolved_sources = [path.resolve() for path in self.sources.values()]
        for source in resolved_sources:
            if not source.is_relative_to(raw):
                raise ConfigurationError("Las fuentes deben estar dentro de raw_root.")
        if len(set(resolved_sources)) != len(resolved_sources):
            raise ConfigurationError("Las fuentes deben ser archivos distintos.")
        if self.ivy_dir is not None:
            validate_ivy_directory(self.ivy_dir, protected_roots=(raw, output))


def load_config(path: Path) -> BronzeConfig:
    path = path.expanduser().resolve()
    try:
        with path.open("rb") as handle:
            data = tomllib.load(handle)
        return config_from_mapping(data, path)
    except (OSError, KeyError, TypeError, AttributeError, tomllib.TOMLDecodeError) as exc:
        raise ConfigurationError(f"Configuración inválida {path}: {exc}") from exc


def load_execution_config(path: Path, *, expected_sha256: str | None = None) -> dict:
    """Load the common execution profile without opening sources or reserving output."""
    try:
        raw = path.expanduser().read_bytes()
        if expected_sha256 is not None and sha256(raw).hexdigest() != expected_sha256:
            raise ConfigurationError('Execution configuration differs from the authorized SHA-256')
        data = tomllib.loads(raw.decode('utf-8'))
    except (OSError, UnicodeError, tomllib.TOMLDecodeError) as exc:
        raise ConfigurationError(f'Invalid execution configuration {path}: {exc}') from exc
    if data.get('profile') not in ('synthetic', 'real'):
        raise ConfigurationError('Execution profile must be synthetic or real')
    return data


def config_from_mapping(data: dict, path: Path) -> BronzeConfig:
    """Validate parsed config with paths relative to its original location."""
    try:
        base = path.parent

        def resolve(value: str) -> Path:
            return (base / Path(value).expanduser()).resolve()

        raw = resolve(data["paths"]["raw_root"])
        output = resolve(data["paths"]["lakehouse_root"])
        spark = data.get("spark", {})
        sources = data["sources"]
        result = BronzeConfig(
            raw_root=raw, lakehouse_root=output,
            electricity=(raw / sources["electricity"]).resolve(),
            metadata=(raw / sources["metadata"]).resolve(),
            data_kind=data["dataset"]["kind"],
            dataset_reference=data["dataset"]["reference"],
            master=spark.get("master", "local[2]"),
            ivy_dir=validate_ivy_directory(
                base / Path(spark["ivy_dir"]).expanduser(), protected_roots=(raw, output)
            ) if "ivy_dir" in spark else None,
            weather=(raw / sources["weather"]).resolve() if "weather" in sources else None,
        )
        result.validate()
        return result
    except (OSError, KeyError, TypeError, AttributeError, tomllib.TOMLDecodeError) as exc:
        raise ConfigurationError(f"Configuración inválida {path}: {exc}") from exc
