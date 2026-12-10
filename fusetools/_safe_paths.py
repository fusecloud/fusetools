"""Path helpers for saving files whose names come from another party."""

from __future__ import annotations

import os
from typing import Any

# MARK: - safe_join


def safe_join(base_dir: Any, name: str) -> str:
    """
    Joins an untrusted file name to a directory so the result stays inside it.

    The name is reduced to its last path component, so separators and ``..``
    cannot move the file elsewhere.

    :param base_dir: Directory to save into. Empty, None or False means the current directory.
    :param name: File name chosen by someone else, such as an email sender or a bucket writer.
    :return: Path inside ``base_dir``.
    """
    base = os.path.realpath(base_dir or ".")
    leaf = os.path.basename(str(name).replace("\\", "/"))
    if leaf in ("", ".", "..") or "\x00" in leaf:
        raise ValueError(f"Unsafe file name: {name!r}")
    path = os.path.join(base, leaf)
    if os.path.dirname(os.path.realpath(path)) != base:
        raise ValueError(f"File name {name!r} resolves outside {base}")
    return path


# MARK: - write_private_file


def write_private_file(path: str, text: str) -> None:
    """
    Writes text to a file that only the current user can read or write (mode 0600).

    :param path: File path.
    :param text: Text to write.
    """
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as f:
        os.chmod(path, 0o600)
        f.write(text)
