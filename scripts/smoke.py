"""Exercise real Nexus processes with private data and loopback-only listeners."""
import contextlib
import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request

http = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def request(node, path, body=None, expected=200):
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request("http://" + node + path, data, {"Content-Type": "application/json"})
    try:
        response = http.open(req, timeout=4)
    except urllib.error.HTTPError as e:
        response = e
    with response:
        if response.status != expected:
            raise RuntimeError((node, path, response.status, response.read()))
        return json.load(response)


def run(binary, root, size):
    with contextlib.ExitStack() as ports:
        nodes = []
        for _ in range(size):
            sock = ports.enter_context(socket.socket())
            sock.bind(("127.0.0.1", 0))
            nodes.append("127.0.0.1:" + str(sock.getsockname()[1]))
    rows = [{"id": n, "peers": ",".join(p for p in nodes if n != p)} for n in nodes]
    manifest = root / "members.json"
    manifest.write_text(json.dumps(rows))
    processes = {}
    status = {}

    def start(data_dir):
        for i, row in enumerate(rows):
            node = row["id"]
            env = dict(os.environ, PORT=node.split(":")[1], NODE_ID="", PEERS="",
                       NEXUS_DEMO="", NEXUS_MEMBERSHIP="")
            if size > 1:
                env.update(NODE_ID=node, PEERS=row["peers"], NEXUS_MEMBERSHIP=str(manifest))
            with (root / f"{i}.log").open("a") as log:
                processes[node] = subprocess.Popen([binary, str(data_dir / f"{i}.wal")],
                                                   env=env, stdout=log, stderr=log)

    def stop(node):
        proc = processes[node]
        if proc.poll() is None:
            proc.terminate()
        try:
            code = proc.wait(timeout=12)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
            raise
        del processes[node]
        if code:
            raise RuntimeError(f"{node} exited {code}")

    def converge(minimum, want):
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            if any(p.poll() is not None for p in processes.values()):
                raise RuntimeError("unexpected exit")
            try:
                status.update({n: request(n, "/raft/status") for n in processes})
                leaders = [n for n in processes if status[n]["role"] == "Leader"]
                if len(leaders) == 1:
                    leader = leaders[0]
                    s = status[leader]
                    idx = s["commit_index"]
                    if (s["writable"] and idx >= minimum and s["term"] > 0 and
                            all(status[n]["leader"] == s["id"]
                                and status[n]["last_index"] == status[n]["commit_index"]
                                == status[n]["applied_index"] == idx
                                and status[n]["term"] == status[n]["applied_term"] == s["term"]
                                and request(n, "/list") == want for n in processes)):
                        return leader
            except (OSError, urllib.error.URLError):
                pass
            time.sleep(0.04)
        raise TimeoutError("cluster failed to converge")

    try:
        start(root)
        leader = converge(1, {})
        if size > 1:
            follower = next(n for n in nodes if n != leader)
            hint = request(follower, "/del", {"key": "x"}, 403)
            if hint["leader"] != leader:
                raise RuntimeError("incorrect leader hint", hint)
        value = 'text, "quoted"\r\nline two'
        idx = request(leader, "/set", {"key": "x", "val": value})["idx"]
        converge(idx, {"x": value})
        request(leader, "/snapshot", {})
        if size > 1:
            stop(leader)
            leader = converge(idx + 1, {"x": value})
        idx = request(leader, "/set", {"key": "empty", "val": ""})["idx"]
        converge(idx, {"x": value, "empty": ""})
        idx = request(leader, "/del", {"key": "x"})["idx"]
        converge(idx, {"empty": ""})
        term = status[leader]["term"]
        for n in list(processes):
            stop(n)
        # Work on a copy of a stopped deployment. Preserve the original set
        # while exercising restore, including a stale former leader.
        backup = {p.name: p.read_bytes() for p in root.glob("*.wal*")}
        restored = root / "restored"
        restored.mkdir()
        for filename in backup:
            shutil.copyfile(root / filename, restored / filename)
        if size > 1:
            env = dict(os.environ, PORT=nodes[0].split(":")[1], NODE_ID=nodes[0],
                       PEERS="", NEXUS_DEMO="", NEXUS_MEMBERSHIP="")
            bad = subprocess.run([binary, str(restored / "0.wal")], env=env, timeout=5,
                                 stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
            if not bad.returncode or b"membership" not in bad.stdout:
                raise RuntimeError("restart without peers did not reject membership", bad.stdout)
            if any((restored / name).read_bytes() != raw for name, raw in backup.items()):
                raise RuntimeError("rejected restart changed data")
        start(restored)
        leader = converge(idx + 1, {"empty": ""})
        s = status[leader]
        if s["term"] <= term:
            raise RuntimeError("term failed to advance on restore")
        if any((root / name).read_bytes() != raw for name, raw in backup.items()):
            raise RuntimeError("backup changed during restore")
        print(f"voters={size} PASS leader={s['id']} term={s['term']} "
              f"commit={s['commit_index']} applied=({s['applied_index']},{s['applied_term']})", flush=True)
    except BaseException:
        print(status, file=sys.stderr)
        for log in root.glob("*.log"):
            print(log, log.read_text()[-1600:], file=sys.stderr)
        raise
    finally:
        for n in list(processes):
            if processes[n].poll() is None:
                stop(n)


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="nexus-smoke-") as tmp:
        binary = str(Path(tmp) / "nexus-server")
        subprocess.run(["go", "build", "-o", binary, "."], check=True)
        for count in (1, 3, 5, 7):
            root = Path(tmp) / str(count)
            root.mkdir()
            run(binary, root, count)
