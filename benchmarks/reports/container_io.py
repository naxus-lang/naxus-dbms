"""Host-side sampling of a service's Linux cgroup. No Docker socket in clients."""
import re
import subprocess as sp


def sample(request):
    match = re.fullmatch(r"lab-io (pg|mysql) (before|after) (nxk_[0-9a-f]{12})", request)
    if not match:
        raise ValueError("invalid lab I/O request")
    db, point, table = match.groups()
    base = ["docker", "compose", "--env-file", "out/lab.env", "-f", "docker/compose.yaml",
            "exec", "-T", db]
    if db == "mysql" and point == "after":
        # Only this disposable InnoDB table. Credentials stay inside the service.
        script = 'export MYSQL_PWD="$MYSQL_ROOT_PASSWORD"; exec mysql -uroot -N lab'
        sp.run(base + ["sh", "-c", script], input=f"FLUSH TABLES {table} FOR EXPORT; UNLOCK TABLES;\n",
               check=True, text=True, timeout=120)
    raw = sp.check_output(base + ["cat", "/sys/fs/cgroup/io.stat"], text=True, timeout=30)
    values = [int(n) for n in re.findall(r"\bwbytes=(\d+)", raw)]
    if not values:
        raise ValueError("missing cgroup I/O accounting")
    return sum(values)
