"""Po bramce 1 wgrywa dane osoby B na HDFS i odpala spark-submit.

Nie uruchamia HDFS, Kafki ani Sparka. Hasła nie wypisuje.
Gdy na n1 nie ma NameNode i Mastera, kończy się bez zmian na klastrze.
"""

from __future__ import annotations

import sys
from pathlib import Path

import paramiko

ROOT = Path(__file__).resolve().parents[1]
HOST = "10.7.11.26"
USER = "student"
REMOTE = "/home/student/os-b"


def credentials() -> tuple[str, str]:
    text = (ROOT / "maszyny wirtualne.txt").read_text(encoding="utf-8")
    for line in text.splitlines():
        parts = line.split()
        if not parts or parts[0] != HOST:
            continue
        login = parts[2] if len(parts) >= 3 else USER
        return login, parts[1]
    raise SystemExit("Brak wpisu n1 w maszyny wirtualne.txt")


def run(client: paramiko.SSHClient, command: str, timeout: int = 120) -> tuple[int, str]:
    print(f"$ {command}", flush=True)
    _stdin, stdout, stderr = client.exec_command(command, timeout=timeout)
    out = stdout.read().decode("utf-8", errors="replace")
    err = stderr.read().decode("utf-8", errors="replace")
    code = stdout.channel.recv_exit_status()
    if out.strip():
        print(out.rstrip())
    if err.strip():
        print(err.rstrip())
    return code, out + err


def upload_tree(sftp: paramiko.SFTPClient, local: Path, remote: str) -> None:
    try:
        sftp.stat(remote)
    except FileNotFoundError:
        sftp.mkdir(remote)
    for path in local.iterdir():
        target = f"{remote}/{path.name}"
        if path.is_dir():
            upload_tree(sftp, path, target)
        else:
            print(f"sftp {path.name} -> {target}", flush=True)
            sftp.put(str(path), target)


def main() -> None:
    client = paramiko.SSHClient()
    client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
    try:
        login, secret = credentials()
        client.connect(HOST, username=login, password=secret, timeout=15, allow_agent=False, look_for_keys=False)
    except Exception as exc:
        print(f"Brak połączenia z n1 ({HOST}): {exc}")
        raise SystemExit(2) from exc

    code, listing = run(client, "jps -l || true")
    if "NameNode" not in listing or "Master" not in listing:
        print("Bramka 1 nie jest spełniona: na n1 nie działa NameNode i Spark Master. Nic nie startuję.")
        client.close()
        raise SystemExit(2)

    run(client, f"mkdir -p {REMOTE}/batch {REMOTE}/contracts {REMOTE}/data/raw")
    sftp = client.open_sftp()
    upload_tree(sftp, ROOT / "batch", f"{REMOTE}/batch")
    upload_tree(sftp, ROOT / "contracts", f"{REMOTE}/contracts")
    upload_tree(sftp, ROOT / "data" / "raw", f"{REMOTE}/data/raw")
    sftp.close()

    command = f"cd {REMOTE} && bash batch/cluster_train.sh"
    code, _output = run(client, command, timeout=60 * 60)
    client.close()
    if code != 0:
        raise SystemExit(code)


if __name__ == "__main__":
    sys.exit(main())
