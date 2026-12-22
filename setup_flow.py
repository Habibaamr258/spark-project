import json, os, ssl, sys, time, uuid
import urllib.request, urllib.parse, urllib.error

HERE = os.path.dirname(os.path.abspath(__file__))
BASE = "https://localhost:8443/nifi-api"
FLOW_FILE = os.path.join(HERE, "nifi-conf-export", "openlibrary-flow.json")


def load_env():
    """Read the NiFi login from .env, so no password is kept in the code."""
    path = os.path.join(HERE, ".env")
    if not os.path.exists(path):
        sys.exit("No .env file. Copy .env.example to .env and fill it in first.")
    env = {}
    with open(path, encoding="utf-8-sig") as f:
        for line in f:
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                k, v = line.split("=", 1)
                env[k.strip()] = v.strip().strip("'\"")
    return env


ENV = load_env()
USER, PWD = ENV.get("NIFI_USERNAME", "student"), ENV.get("NIFI_PASSWORD", "")
ctx = ssl._create_unverified_context()


def raw(method, path, data=None, headers=None):
    req = urllib.request.Request(BASE + path, data=data, headers=headers or {}, method=method)
    try:
        with urllib.request.urlopen(req, context=ctx, timeout=180) as r:
            return r.read().decode()
    except urllib.error.HTTPError as e:
        print("ERROR", e.code, path, e.read().decode())
        sys.exit(1)


form = urllib.parse.urlencode({"username": USER, "password": PWD}).encode()
tok = raw("POST", "/access/token", form, {"Content-Type": "application/x-www-form-urlencoded"})
H = {"Authorization": "Bearer " + tok}


def api(method, path, body=None):
    h = dict(H)
    d = None
    if body is not None:
        d = json.dumps(body).encode()
        h["Content-Type"] = "application/json"
    return json.loads(raw(method, path, d, h))


def find_group():
    root = api("GET", "/flow/process-groups/root")["processGroupFlow"]
    for g in root["flow"]["processGroups"]:
        if g["component"]["name"] == "openlibrary-flow":
            return root["id"], g["id"]
    return root["id"], None


def replace_flow():
    root_id, gid = find_group()
    if gid:
        print("Deleting old group", gid)
        # NiFi refuses to disable the cache services while DetectDuplicate runs.
        api("PUT", "/flow/process-groups/" + gid, {"id": gid, "state": "STOPPED"})
        time.sleep(5)
        api("PUT", "/flow/process-groups/%s/controller-services" % gid, {"id": gid, "state": "DISABLED"})
        time.sleep(8)
        ver = api("GET", "/process-groups/" + gid)["revision"]["version"]
        raw("DELETE", "/process-groups/%s?version=%s&clientId=cli" % (gid, ver), None, H)
        print("Deleted.")
    b = "----" + uuid.uuid4().hex

    def field(n, v):
        return ('--%s\r\nContent-Disposition: form-data; name="%s"\r\n\r\n%s\r\n' % (b, n, v)).encode()

    body = field("groupName", "openlibrary-flow") + field("positionX", "100") + field("positionY", "100")
    body += field("clientId", "cli") + field("disconnectedNodeAcknowledged", "false")
    body += ('--%s\r\nContent-Disposition: form-data; name="file"; filename="flow.json"\r\n'
             'Content-Type: application/json\r\n\r\n' % b).encode()
    body += open(FLOW_FILE, "rb").read() + ("\r\n--%s--\r\n" % b).encode()
    h = dict(H)
    h["Content-Type"] = "multipart/form-data; boundary=" + b
    new = json.loads(raw("POST", "/process-groups/%s/process-groups/upload" % root_id, body, h))
    nid = new["id"]
    print("Uploaded new group", nid)
    time.sleep(3)
    api("PUT", "/flow/process-groups/%s/controller-services" % nid, {"id": nid, "state": "ENABLED"})
    time.sleep(8)
    print("Controller services enabled")
    return nid


def add_publish(pg):
    flow = api("GET", "/flow/process-groups/" + pg)["processGroupFlow"]["flow"]
    names = [p["component"]["name"] for p in flow["processors"]]
    print("Processors in flow:", names)
    name = "PublishKafka_2_6 - Send to Kafka"
    if name in names:
        print("PublishKafka already exists")
        return
    f = flow["funnels"][0]
    fx, fy = f["position"]["x"], f["position"]["y"]

    def add(kind, comp):
        url = "/process-groups/%s/%s" % (pg, kind)
        return api("POST", url, {"revision": {"version": 0}, "component": comp})["id"]

    k = add("processors", {
        "type": "org.apache.nifi.processors.kafka.pubsub.PublishKafka_2_6",
        "name": name,
        "position": {"x": fx + 300, "y": fy},
        "config": {
            "properties": {"bootstrap.servers": "kafka:29092", "topic": "openlibrary-changes",
                           "acks": "all", "use-transactions": "false"},
            "autoTerminatedRelationships": ["success"]}})
    ff = add("funnels", {"position": {"x": fx + 300, "y": fy + 250}})

    def conn(s, st, d, dt, rel):
        add("connections", {"source": {"id": s, "groupId": pg, "type": st},
                            "destination": {"id": d, "groupId": pg, "type": dt},
                            "selectedRelationships": rel})

    conn(f["id"], "FUNNEL", k, "PROCESSOR", [])
    conn(k, "PROCESSOR", ff, "FUNNEL", ["failure"])
    print("Added PublishKafka_2_6")


def start(pg):
    fl = api("GET", "/flow/process-groups/" + pg)["processGroupFlow"]["flow"]
    todo = [p for p in fl["processors"] if "InvokeHTTP" not in p["component"]["name"]]
    ports = []
    for g in fl["processGroups"]:
        # "Save fallback" makes its own API call, so it is only started by hand.
        if not g["component"]["name"].startswith("Fallback"):
            continue
        sub = api("GET", "/flow/process-groups/" + g["id"])["processGroupFlow"]["flow"]
        todo += sub["processors"]
        ports += sub["outputPorts"]
    for p in todo:
        api("PUT", "/processors/%s/run-status" % p["id"], {"revision": p["revision"], "state": "RUNNING"})
        print("started:", p["component"]["name"])
    for p in ports:
        api("PUT", "/output-ports/%s/run-status" % p["id"], {"revision": p["revision"], "state": "RUNNING"})
        print("started port:", p["component"]["name"])


mode = sys.argv[1] if len(sys.argv) > 1 else "build"
if mode == "build":
    add_publish(replace_flow())
elif mode == "start":
    _, gid = find_group()
    start(gid)