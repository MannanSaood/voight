"""Joins the machines of one CI run into a private network.

GitHub's machines have no address of their own on the internet, but most keep one
outside port for everything that one socket sends. Each machine finds out that
port, tells the others through the run's artifacts, and sets up WireGuard to all
of them. Machines that cannot reach the rest are left out. Private keys stay on
their machine. The artifacts hold addresses and public keys only.

  mesh.py address <me>          writes address.json
  mesh.py link <me> <total>     sets up wg0, writes links.json
  mesh.py choose <me> <total>   writes the result to GITHUB_ENV
"""
import io, json, os, socket, struct, subprocess, sys, time, zipfile

PORT, NET = 51820, "10.77.0."
SERVERS = [("stun.cloudflare.com", 3478), ("stun.l.google.com", 19302)]
KEY = os.path.expanduser("~/wg.key")


def sh(*args, **more):
    return subprocess.run(args, check=True, capture_output=True, text=True, **more).stdout.strip()


def outside(sock, host, port):
    """The address that a STUN server sees for this socket (RFC 8489)."""
    sock.settimeout(3)
    for _ in range(4):
        try:
            sock.sendto(struct.pack("!HHI", 1, 0, 0x2112A442) + os.urandom(12), (socket.gethostbyname(host), port))
            data, _ = sock.recvfrom(2048)
        except OSError:
            continue
        i = 20
        while i + 4 <= len(data):
            kind, n = struct.unpack("!HH", data[i:i + 4])
            if kind == 0x20:
                p = struct.unpack("!H", data[i + 6:i + 8])[0] ^ 0x2112
                ip = struct.unpack("!I", data[i + 8:i + 12])[0] ^ 0x2112A442
                return [socket.inet_ntoa(struct.pack("!I", ip)), p]
            i += 4 + n + (-n % 4)
    return None


def artifacts(prefix, name, total, limit, meanwhile=lambda: None):
    """What the machines have uploaded under this prefix, by machine."""
    api = f"repos/{os.environ['GITHUB_REPOSITORY']}/actions"
    get = lambda path: subprocess.run(["gh", "api", path], capture_output=True).stdout
    out, end = {}, time.time() + limit
    while len(out) < total and time.time() < end:
        meanwhile()
        try:
            found = json.loads(get(f"{api}/runs/{os.environ['GITHUB_RUN_ID']}/artifacts?per_page=100"))["artifacts"]
            for a in found:
                n = a["name"].removeprefix(prefix)
                if a["name"].startswith(prefix) and int(n) not in out:
                    z = zipfile.ZipFile(io.BytesIO(get(f"{api}/artifacts/{a['id']}/zip")))
                    out[int(n)] = json.loads(z.read(name))
        except (ValueError, KeyError, zipfile.BadZipFile):
            pass
        time.sleep(3)
    return out


def udp():
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    s.bind(("0.0.0.0", PORT))
    return s


def address(me):
    os.umask(0o077)
    with open(KEY, "w") as f:
        f.write(sh("wg", "genkey"))
    s = udp()
    seen = [outside(s, *x) for x in SERVERS]
    usable = seen[0] is not None and seen[0] == seen[1]
    print("usable:", usable)
    with open("address.json", "w") as f:
        json.dump({"endpoint": seen[0] if usable else None, "key": sh("wg", "pubkey", input=open(KEY).read())}, f)


def link(me, total):
    s = udp()
    everyone = artifacts("address-", "address.json", total, 240, lambda: [outside(s, *x) for x in SERVERS])
    s.close()
    peers = {n: a for n, a in everyone.items() if a["endpoint"] and n != me}
    if me not in everyone or not everyone[me]["endpoint"]:
        peers = {}
    sh("sudo", "ip", "link", "add", "wg0", "type", "wireguard")
    sh("sudo", "wg", "set", "wg0", "listen-port", str(PORT), "private-key", KEY)
    for n, a in peers.items():
        sh("sudo", "wg", "set", "wg0", "peer", a["key"], "allowed-ips", f"{NET}{n + 1}/32", "endpoint", "%s:%d" % tuple(a["endpoint"]), "persistent-keepalive", "10")
    sh("sudo", "ip", "address", "add", f"{NET}{me + 1}/24", "dev", "wg0")
    sh("sudo", "ip", "link", "set", "wg0", "mtu", "1380", "up")
    reached, end = set(), time.time() + 90
    while len(reached) < len(peers) and time.time() < end:
        for n in set(peers) - reached:
            if subprocess.run(["ping", "-c1", "-W1", f"{NET}{n + 1}"], capture_output=True).returncode == 0:
                reached.add(n)
    print("machine", me, "reaches", sorted(reached), "of", sorted(peers))
    with open("links.json", "w") as f:
        json.dump(sorted(reached), f)


def choose(me, total):
    """The same answer on each machine: a group in which everyone reaches everyone."""
    links = {n: set(x) for n, x in artifacts("links-", "links.json", total, 240).items()}
    group = []
    for n in sorted(links, key=lambda n: (-len(links[n]), n)):
        if all(n in links[m] and m in links[n] for m in group):
            group.append(n)
    group.sort()
    print("the cluster has machines", group)
    role = "none" if me not in group or len(group) < 2 else "server" if me == group[0] else "agent"
    if len(group) < 2 and me == 0:
        sys.exit("no two machines reach each other")
    # The last machine holds brokers only, so that it can be cut off.
    taint = "--node-taint voight/brokers=only:NoSchedule" if role == "agent" and me == group[-1] else ""
    with open(os.environ["GITHUB_ENV"], "a") as f:
        f.write(f"ROLE={role}\nMACHINES={len(group)}\nMY_IP={NET}{me + 1}\nSERVER_IP={NET}{group[0] + 1 if group else 0}\nTAINT={taint}\n")


me = int(sys.argv[2])
{"address": lambda: address(me), "link": lambda: link(me, int(sys.argv[3])), "choose": lambda: choose(me, int(sys.argv[3]))}[sys.argv[1]]()
