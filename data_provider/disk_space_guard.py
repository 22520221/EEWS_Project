
import math
import shutil

from pathlib import Path


GIB = 1024 ** 3


class InsufficientDiskSpaceError(RuntimeError):
    pass


def get_disk_usage(path):
    """
    Return disk usage for the filesystem
    containing the specified path.
    """

    target = Path(path).resolve()

    # Find the nearest existing parent.
    while not target.exists():
        parent = target.parent

        if parent == target:
            raise FileNotFoundError(target)

        target = parent

    return shutil.disk_usage(target)


def check_disk_space(
    path,
    minimum_free_gib,
    required_bytes=0,
):
    minimum_free_gib = float(
        minimum_free_gib
    )

    if (
        not math.isfinite(minimum_free_gib)
        or minimum_free_gib < 0
    ):
        raise ValueError(
            "Minimum free disk GiB must be "
            "finite and non-negative"
        )

    if (
        not isinstance(required_bytes, int)
        or isinstance(required_bytes, bool)
        or required_bytes < 0
    ):
        raise ValueError(
            "Required bytes must be "
            "a non-negative integer"
        )

    usage = get_disk_usage(path)

    reserve_bytes = math.ceil(
        minimum_free_gib * GIB
    )

    minimum_required_bytes = (
        reserve_bytes + required_bytes
    )

    return {
        "path": str(Path(path).resolve()),
        "total_bytes": usage.total,
        "used_bytes": usage.used,
        "free_bytes": usage.free,
        "reserve_bytes": reserve_bytes,
        "required_bytes": required_bytes,
        "minimum_required_bytes": (
            minimum_required_bytes
        ),
        "available_bytes": max(
            0,
            usage.free - reserve_bytes,
        ),
        "free_gib": usage.free / GIB,
        "allowed": (
            usage.free >= minimum_required_bytes
        ),
    }


def ensure_disk_space(
    path,
    minimum_free_gib,
    required_bytes=0,
):
    result = check_disk_space(
        path,
        minimum_free_gib,
        required_bytes,
    )

    if not result["allowed"]:
        raise InsufficientDiskSpaceError(
            f"Insufficient disk space: "
            f"free={result['free_gib']:.4f} GiB, "
            f"reserve={minimum_free_gib} GiB, "
            f"required={required_bytes} bytes, "
            f"path={result['path']}"
        )

    return result
