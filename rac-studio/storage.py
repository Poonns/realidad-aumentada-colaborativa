"""Inventario y borrado explícito de sesiones cerradas de Studio."""
from contextlib import contextmanager, ExitStack
from fnmatch import fnmatchcase
from hashlib import sha256
from pathlib import Path
from uuid import uuid4
import csv
import fcntl
import json
import os
import re
import stat


RECORDING_REMOVED = "recording-removed.json"
SESSION_REMOVAL = "session-removal.json"
STAGED = ".deleting-"
SESSION_ID = re.compile(r"(?:[0-9a-f]{32}|rac-[0-9a-f]{12}(?:-[0-9a-f]{8})?)")
DIRECTORY = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
REGULAR = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK


def session_id(value):
    if not isinstance(value, str) or not SESSION_ID.fullmatch(value):
        raise ValueError("Sesión inválida")
    return value


@contextmanager
def directory(path, parent=None):
    fd = os.open(path, DIRECTORY, dir_fd=parent)
    try:
        yield fd
    finally:
        os.close(fd)


def checked_root(root):
    root = Path(root).absolute()
    if root.resolve() != root:
        raise ValueError("La carpeta de almacenamiento contiene un enlace simbólico")
    return root


def entry(parent, name):
    try:
        return os.stat(name, dir_fd=parent, follow_symlinks=False)
    except FileNotFoundError:
        return None


def regular(parent, name):
    fd = os.open(name, REGULAR, dir_fd=parent)
    if not stat.S_ISREG(os.fstat(fd).st_mode):
        os.close(fd)
        raise ValueError(f"Archivo no ordinario: {name}")
    return os.fdopen(fd, encoding="utf-8", newline="")


def result_record(folder, session):
    with regular(folder, "studio-result.json") as stream:
        result = json.load(stream)
        if not isinstance(result, dict) or result.get("session") != session:
            raise ValueError("La sesión carece de un resultado final de Studio")
        return result


def recording_removed(folder):
    state = entry(folder, RECORDING_REMOVED)
    if state is not None and not stat.S_ISREG(state.st_mode):
        raise ValueError("Marcador de grabación inválido")
    return state is not None


@contextmanager
def session_lock(root_fd, name, *, deleting=False):
    with directory(name, root_fd) as folder:
        try:
            fcntl.flock(folder, (fcntl.LOCK_EX if deleting else fcntl.LOCK_SH) | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise ValueError("La grabación o sesión está en uso") from exc
        current = entry(root_fd, name)
        opened = os.fstat(folder)
        if current is None or (current.st_dev, current.st_ino) != (opened.st_dev, opened.st_ino):
            raise ValueError("La sesión cambió. Actualiza el inventario.")
        yield folder


@contextmanager
def use(job, *, recording=False):
    name = session_id(job.name)
    with directory(checked_root(job.parent)) as root_fd, session_lock(root_fd, name) as folder:
        run = result_record(folder, name)
        if recording and (recording_removed(folder) or not run.get("replay")):
            raise ValueError("La reproducción no está disponible")
        yield


def attributes(path, info):
    return (path, info.st_size, info.st_dev, info.st_ino, info.st_mtime_ns)


def tree(folder, prefix="", device=None):
    device = os.fstat(folder).st_dev if device is None else device
    for name in sorted(os.listdir(folder)):
        info = entry(folder, name)
        if info is None:
            raise ValueError("La sesión cambió. Actualiza el inventario.")
        path = prefix + name
        if info.st_dev != device:
            raise ValueError(f"Volumen externo dentro de la sesión: {path}")
        if stat.S_ISDIR(info.st_mode):
            with directory(name, folder) as child:
                yield from tree(child, path + "/", device)
        elif stat.S_ISREG(info.st_mode):
            yield attributes(path, info)
        else:
            raise ValueError(f"La sesión contiene un enlace o archivo no ordinario: {path}")


def is_recording(path):
    if path == "replay-index.json":
        return True
    parts = path.split("/")
    return len(parts) == 3 and parts[0] == "reports" and (
        parts[-1] in {"positions.racbin", "positions.json"} or fnmatchcase(parts[-1], "*ruta*.json"))


def scan(root_fd):
    sessions, unsafe = [], 0
    for name in os.listdir(root_fd):
        staged = name.startswith(STAGED)
        session = name[len(STAGED):] if staged else name
        if not SESSION_ID.fullmatch(session):
            continue
        try:
            with directory(name, root_fd) as folder:
                info = entry(folder, "studio-result.json")
                if not staged and info is None:
                    continue  # activo, interrumpido o ajeno al catálogo final
                if staged:
                    with regular(folder, SESSION_REMOVAL) as stream:
                        if json.load(stream) != {"session": session}:
                            raise ValueError("Borrado pendiente sin identidad")
                result = {} if staged else result_record(folder, session)
                files = list(tree(folder))
                recordings = [row for row in files if is_recording(row[0])]
                sessions.append(dict(session=session, name=name, staged=staged, files=files, recording=recordings,
                    removed=False if staged else recording_removed(folder), n=result.get("n"), v=result.get("v"), i=result.get("i"),
                    stamp=(info.st_mtime_ns if info else os.fstat(folder).st_mtime_ns)))
        except (OSError, ValueError):
            unsafe += 1
    return sorted(sessions, key=lambda row: (row["stamp"], row["session"]), reverse=True), unsafe


def inventory(root):
    root = checked_root(root)
    if not root.exists():
        return dict(unsafe=0, sessions=[])
    with directory(root) as root_fd:
        sessions, unsafe = scan(root_fd)
    return dict(unsafe=unsafe, sessions=[{**{k: row[k] for k in ("session", "staged", "removed", "n", "v", "i")},
        "recording_bytes": sum(file[1] for file in row["recording"]),
        "total_bytes": sum(file[1] for file in row["files"])} for row in sessions])


def plan(action, session, sessions):
    if action == "old-recordings" and session is None:
        captures = [row for row in sessions if row["recording"] and not row["staged"]]
        latest = next((row for row in captures if not row["removed"]), None)
        targets = [row for row in captures if row is not latest]
    elif action in ("recording", "session"):
        targets = [row for row in sessions if row["session"] == session_id(session)
                   and (action == "session" or row["recording"] and not row["staged"])]
        if len(targets) > 1:
            raise ValueError("La sesión tiene un borrado pendiente")
    else:
        raise ValueError("Operación de almacenamiento inválida")
    if not targets:
        raise ValueError("No hay archivos disponibles para esta operación")
    key = "files" if action == "session" else "recording"
    entries = [(row["name"], row[key]) for row in targets]
    receipt = sha256(json.dumps([action, entries], separators=(",", ":")).encode()).hexdigest()
    summary = dict(receipt=receipt, bytes=sum(file[1] for _, files in entries for file in files),
                   files=sum(len(files) for _, files in entries), sessions=[row["session"] for row in targets])
    return summary, targets


def preview(root, action, session):
    with directory(checked_root(root)) as root_fd:
        return plan(action, session, scan(root_fd)[0])[0]


@contextmanager
def atomic_text(folder, name):
    temp = ".write-" + uuid4().hex
    fd = os.open(temp, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600, dir_fd=folder)
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="") as stream:
            yield stream
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temp, name, src_dir_fd=folder, dst_dir_fd=folder)
    finally:
        if entry(folder, temp) is not None:
            os.unlink(temp, dir_fd=folder)


def remove_recording(folder, files):
    if not recording_removed(folder):
        # El marcador compromete el estado antes del primer unlink. Si un unlink falla, el resto queda reintentable.
        with atomic_text(folder, RECORDING_REMOVED) as stream:
            json.dump({"removed": True}, stream)
    with directory("reports", folder) as reports:
        for path, *old in files:
            _, producer, filename = path.split("/")
            with directory(producer, reports) as source:
                info = entry(source, filename)
                if info is None or not stat.S_ISREG(info.st_mode) or attributes(path, info)[1:] != tuple(old):
                    raise ValueError("La grabación cambió. Revisa el espacio y completa el borrado.")
                os.unlink(filename, dir_fd=source)


def forget_csv(root_fd, session):
    if entry(root_fd, "study.csv") is None:
        return
    with regular(root_fd, "study.csv") as original:
        rows = csv.reader(original)
        header = next(rows, None)
        if not header or "session" not in header:
            raise ValueError("El CSV de Studio carece de una columna de sesión")
        field = header.index("session")
        with atomic_text(root_fd, "study.csv") as stream:
            writer = csv.writer(stream)
            writer.writerow(header)
            for row in rows:
                if len(row) <= field or row[field] != session:
                    writer.writerow(row)


def purge(folder, device, preserve=None):
    for name in os.listdir(folder):
        if name == preserve:
            continue
        info = entry(folder, name)
        if info is None:
            continue
        if info.st_dev != device:
            raise ValueError("El directorio en borrado contiene un volumen externo")
        if stat.S_ISDIR(info.st_mode):
            with directory(name, folder) as child:
                purge(child, device)
            os.rmdir(name, dir_fd=folder)
        elif stat.S_ISREG(info.st_mode):
            os.unlink(name, dir_fd=folder)
        else:
            raise ValueError("El directorio en borrado contiene un enlace o archivo no ordinario")


def remove_session(root_fd, folder, row):
    session = row["session"]
    staged = STAGED + session
    if not row["staged"]:
        if entry(root_fd, staged) is not None:
            raise ValueError("Ya hay un borrado pendiente para esta sesión")
        with atomic_text(folder, SESSION_REMOVAL) as stream:
            json.dump({"session": session}, stream)
        # La sesión desaparece del catálogo de una vez. Incluso tras un corte, el directorio temporal sigue aislado.
        os.rename(session, staged, src_dir_fd=root_fd, dst_dir_fd=root_fd)
    try:
        forget_csv(root_fd, session)
    except (OSError, ValueError):
        if not row["staged"]:
            os.rename(staged, session, src_dir_fd=root_fd, dst_dir_fd=root_fd)
            os.unlink(SESSION_REMOVAL, dir_fd=folder)
        raise
    purge(folder, os.fstat(folder).st_dev, preserve=SESSION_REMOVAL)
    os.unlink(SESSION_REMOVAL, dir_fd=folder)
    os.rmdir(staged, dir_fd=root_fd)


def delete(root, action, session, receipt):
    with directory(checked_root(root)) as root_fd, ExitStack() as locks:
        summary, targets = plan(action, session, scan(root_fd)[0])
        if receipt != summary["receipt"]:
            raise ValueError("El inventario cambió. Revisa el espacio y confirma de nuevo.")
        folders = [locks.enter_context(session_lock(root_fd, row["name"], deleting=True)) for row in targets]
        key = "files" if action == "session" else "recording"
        for folder, row in zip(folders, targets):
            current = [record for record in tree(folder) if action == "session" or is_recording(record[0])]
            if current != row[key]:
                raise ValueError("El inventario cambió. Revisa el espacio y confirma de nuevo.")
        for folder, row in zip(folders, targets):
            if action == "session":
                remove_session(root_fd, folder, row)
            else:
                remove_recording(folder, row["recording"])
        return summary


def visible_result(folder, session):
    run = result_record(folder, session)
    if recording_removed(folder):
        run.update(replay=False, recording_removed=True)
    return run


def history(root):
    root = checked_root(root)
    if not root.exists():
        return []
    results = []
    with directory(root) as root_fd:
        for name in os.listdir(root_fd):
            if not SESSION_ID.fullmatch(name):
                continue
            try:
                with directory(name, root_fd) as folder:
                    run = visible_result(folder, name)
                    results.append((entry(folder, "studio-result.json").st_mtime_ns, run))
            except (OSError, ValueError, AttributeError):
                continue
    return [run for _, run in sorted(results, key=lambda row: row[0], reverse=True)]
