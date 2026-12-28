"""Synthetic host configuration only. No login or external connection."""

import shutil
import subprocess
from unittest.mock import patch

import pytest

from agent_link.bridge import forward


@pytest.mark.parametrize("host", ["", "-F", "bad host", "user@host", "host;cmd", "a\nb", "/file"])
def test_only_host_aliases(host):
    with patch("subprocess.run") as run, pytest.raises(ValueError):
        forward(host, 18736)
    run.assert_not_called()


def test_unavailable_and_failed_connections():
    with patch("shutil.which", return_value=None), pytest.raises(ValueError, match="OpenSSH"):
        forward("example", 18736)
    with patch("shutil.which", return_value="ssh"), patch("subprocess.run") as run:
        run.return_value.returncode = 255
        with pytest.raises(ValueError, match="255"):
            forward("example", 18736)
        run.assert_called_once()


def test_ssh_configuration(tmp_path):
    ssh = shutil.which("ssh")
    if not ssh:
        pytest.skip("Optional OpenSSH client unavailable")
    with patch("subprocess.run") as run:
        run.return_value.returncode = 0
        forward("example", 18737)
    args = run.call_args.args[0]
    assert args[-3:] == ["-L", "127.0.0.1:18737:127.0.0.1:18737", "example"]
    assert {"-N", "-T", "-a", "-x", "-oStrictHostKeyChecking=yes"} <= set(args)
    config = tmp_path / "empty"
    config.write_text("")
    # -G prints the effective configuration without connecting to any host.
    text = subprocess.check_output([ssh, "-G", "-F", str(config), *args[1:]], text=True)
    assert "exitonforwardfailure yes" in text
    assert "batchmode yes" in text
    assert "forwardagent no" in text
