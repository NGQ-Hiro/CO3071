import shlex
import subprocess
from concurrent.futures import ThreadPoolExecutor


def _commands(iface):
    i = shlex.quote(iface)
    return {
        "cpu": "top -bn1 | grep 'Cpu(s)' | awk '{print 100 - $8}'",
        "memory": "free | awk '/^Mem:/ { printf(\"%.2f\\n\", $3/$2 * 100) }'",
        "disk read": "iostat -d -k 1 2 | awk 'NR>7 {read+=$3} END {print read}'",
        "disk write": "iostat -d -k 1 2 | awk 'NR>7 {write+=$4} END {print write}'",
        "net in": f"ifstat -i {i} 1 1 | awk 'NR>2 {{print $1}}'",
        "net out": f"ifstat -i {i} 1 1 | awk 'NR>2 {{print $2}}'",
    }


def _run(cmd):
    try:
        out = subprocess.run(cmd, shell=True, capture_output=True, text=True, timeout=10).stdout
        return float(out.strip())
    except (ValueError, subprocess.SubprocessError):
        return None  # tool missing or odd output: skip this metric


def collect(iface="eth0", metrics=None):
    """Return {metric_name: value} for the wanted metrics (default: all 6).
    Names are the Lab 4 config names. Unknown names are ignored; metrics that fail are left out."""
    cmds = {k: v for k, v in _commands(iface).items() if metrics is None or k in metrics}
    if not cmds:
        return {}
    with ThreadPoolExecutor(len(cmds)) as pool:  # iostat/ifstat sleep 1s each, so run in parallel
        values = pool.map(_run, cmds.values())
    return {name: v for name, v in zip(cmds, values) if v is not None}


if __name__ == "__main__":
    print(collect())
