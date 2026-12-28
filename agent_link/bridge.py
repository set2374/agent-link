"""Keep one project reachable through an existing, trusted OpenSSH host alias."""

import re
import shutil
import subprocess


def forward(alias: str, port: int) -> None:
    """Run in the foreground. Host authentication and forwarding policy belong to SSH."""
    if not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_.-]{0,252}", alias):
        raise ValueError("Use a host name or an SSH config alias, without user or options")
    if not 1 <= port <= 65535:
        raise ValueError("Invalid port")
    ssh = shutil.which("ssh")
    if not ssh:
        raise ValueError("Install the OpenSSH client and put ssh on PATH")
    args = [
        ssh,
        "-N",
        "-T",
        "-n",
        "-a",
        "-x",
        "-oBatchMode=yes",
        "-oStrictHostKeyChecking=yes",
        "-oUpdateHostKeys=no",
        "-oExitOnForwardFailure=yes",
        "-oControlPath=none",
        "-oPermitLocalCommand=no",
        "-oForkAfterAuthentication=no",
        "-oConnectTimeout=15",
        "-oServerAliveInterval=20",
        "-oServerAliveCountMax=3",
        "-L",
        f"127.0.0.1:{port}:127.0.0.1:{port}",
        alias,
    ]
    try:
        result = subprocess.run(args, check=False)
    except KeyboardInterrupt:
        return
    if result.returncode:
        raise ValueError(f"SSH bridge exited with status {result.returncode}")
