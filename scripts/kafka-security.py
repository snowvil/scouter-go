#!/usr/bin/env python3
"""Pulse Kafka 송신의 TLS·SCRAM-SHA-512를 격리된 실제 broker로 검증한다.

scripts/kafka-local.py의 broker 하나에 listener를 더 연다(모두 127.0.0.1의 빈 포트).
  plain    PLAINTEXT       topic 생성·ACL·소비(ANONYMOUS는 super user)
  scram    SASL_PLAINTEXT
  tls      SSL
  both     SASL_SSL
  reauth   SASL_SSL, connections.max.reauth.ms=5000
  badhost  SSL, 인증서의 이름이 접속 주소와 다름
계정·CA·인증서는 실행마다 --dir 아래에 새로 만든다. 다운로드하지 않는다.

  kafka-security.py --dir D up
  kafka-security.py --dir D run --bin DIR [SCENARIO ...]   (DIR: scouter-go, scouter-replay, kafka.test)
  kafka-security.py --dir D down

DIR 준비: go build -o DIR/ ./cmd/scouter-go ./cmd/scouter-replay
         go test -c -o DIR/kafka.test ./internal/pulse/kafka
각 시나리오는 JSON 한 줄을 출력하고, 기대와 다르면 "ok": false이며 종료 코드가 1이다.
--server로 다른 scouter-go를 지정하면 이전 빌드와 비교할 수 있다.
"""

import argparse
import importlib.util
import json
import os
import re
import secrets
import signal
import socket
import subprocess
import sys
import threading
import time
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
spec = importlib.util.spec_from_file_location("kafka_local", os.path.join(HERE, "kafka-local.py"))
kl = importlib.util.module_from_spec(spec)
spec.loader.exec_module(kl)

USER = "scouter-test"
LISTENERS = {"scram": "SASL_PLAINTEXT", "tls": "SSL", "both": "SASL_SSL", "reauth": "SASL_SSL", "badhost": "SSL"}
REAUTH_MS = 5000
PARTITIONS = 3


class Lab:
    def __init__(self, args):
        self.args = args
        self.dir = os.path.abspath(args.dir)
        os.makedirs(self.dir, exist_ok=True)
        self.p = kl.paths(self.dir)
        self.state_path = os.path.join(self.dir, "security.json")
        self.kargs = argparse.Namespace(dir=self.dir, java_home=args.java_home, kafka_home=args.kafka_home,
                                        gradle_cache=None, port=0, controller_port=0, timeout=60, heap="512m", log_level="info")
        self.state = json.load(open(self.state_path)) if os.path.isfile(self.state_path) else None

    # ---- broker

    def keytool(self, *a):
        subprocess.run([os.path.join(kl.java_home(self.kargs), "bin", "keytool"), *a], check=True, capture_output=True)

    def make_certs(self, password):
        d = self.dir
        ks = lambda name: ["-keystore", os.path.join(d, name + ".p12"), "-storetype", "PKCS12", "-storepass", password]
        ec = ["-keyalg", "EC", "-groupname", "secp256r1", "-validity", "2"]
        for ca in ("ca", "other-ca"):
            self.keytool("-genkeypair", "-alias", "ca", "-dname", "CN=" + ca, "-ext", "bc:c", *ec, *ks(ca))
            self.keytool("-exportcert", "-rfc", "-alias", "ca", "-file", os.path.join(d, ca + ".pem"), *ks(ca))
        for name, san in (("server", "ip:127.0.0.1"), ("badhost", "dns:kafka.invalid")):
            csr, crt = os.path.join(d, name + ".csr"), os.path.join(d, name + ".pem")
            self.keytool("-genkeypair", "-alias", "server", "-dname", "CN=" + name, *ec, *ks(name))
            self.keytool("-certreq", "-alias", "server", "-file", csr, *ks(name))
            self.keytool("-gencert", "-rfc", "-alias", "ca", "-infile", csr, "-outfile", crt, "-ext", "san=" + san, "-validity", "2", *ks("ca"))
            self.keytool("-importcert", "-noprompt", "-alias", "ca", "-file", os.path.join(d, "ca.pem"), *ks(name))
            self.keytool("-importcert", "-noprompt", "-alias", "server", "-file", crt, *ks(name))

    def up(self):
        if self.state is None:
            os.chmod(self.dir, 0o700)
            password, store = secrets.token_urlsafe(18), secrets.token_urlsafe(18)
            ports = set()
            while len(ports) < len(LISTENERS) + 2:
                ports.add(kl.free_port())
            ports = sorted(ports)
            self.state = {"password": password, "store": store, "plain": ports[0], "controller": ports[1],
                          "ports": dict(zip(LISTENERS, ports[2:]))}
            self.make_certs(store)
            json.dump(self.state, open(self.state_path, "w"))
        self.start_broker()

    def start_broker(self):
        original, st = kl.write_config, self.state

        def write_config(p, port, cport, rt):
            original(p, port, cport, rt)
            rt["format_extra"] += ["--add-scram", f"SCRAM-SHA-512=[name={USER},password={st['password']}]"]
            at = "".join(f",{n.upper()}://127.0.0.1:{x}" for n, x in st["ports"].items())
            lines = [f"listeners=PLAINTEXT://127.0.0.1:{port},CONTROLLER://127.0.0.1:{cport}{at}",
                     f"advertised.listeners=PLAINTEXT://127.0.0.1:{port},CONTROLLER://127.0.0.1:{cport}{at}",
                     "listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT" + "".join(f",{n.upper()}:{v}" for n, v in LISTENERS.items()),
                     "authorizer.class.name=org.apache.kafka.metadata.authorizer.StandardAuthorizer",
                     "super.users=User:ANONYMOUS",
                     "sasl.enabled.mechanisms=SCRAM-SHA-512"]
            for n, proto in LISTENERS.items():
                pre = f"listener.name.{n}."
                if "SASL" in proto:
                    lines.append(pre + "scram-sha-512.sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required;")
                if "SSL" in proto:
                    store = "badhost" if n == "badhost" else "server"
                    lines += [pre + "ssl.keystore.type=PKCS12", pre + "ssl.keystore.location=" + os.path.join(self.dir, store + ".p12"),
                              pre + "ssl.keystore.password=" + st["store"], pre + "ssl.key.password=" + st["store"]]
            lines.append(f"listener.name.reauth.scram-sha-512.connections.max.reauth.ms={REAUTH_MS}")
            with open(p["config"], "a", encoding="utf-8") as f:
                f.write("\n".join(lines) + "\n")

        kl.write_config = write_config
        self.kargs.port, self.kargs.controller_port = st["plain"], st["controller"]
        try:
            with open(os.devnull, "w") as null:
                saved, sys.stdout = sys.stdout, null
                try:
                    kl.cmd_start(self.kargs)
                finally:
                    sys.stdout = saved
        finally:
            kl.write_config = original

    def stop_broker(self):
        self.kargs.timeout = 30
        kl.cmd_stop(self.kargs)
        self.kargs.timeout = 60

    def topics(self, names, acls):
        """topic을 만들고 USER에게 acls의 권한만 준다. acls: [(topic, operation)]"""
        rt = kl.resolve_runtime(self.kargs, self.p)
        java = [os.path.join(kl.java_home(self.kargs), "bin", "java"), "-Xmx256m", *rt["log_opts"](self.p["logs"], "tools.log", "warn"),
                "-cp", os.pathsep.join(rt["broker_cp"])]

        def tool(name, *a):
            r = subprocess.run([*java, name, "--bootstrap-server", f"127.0.0.1:{self.state['plain']}", *a], capture_output=True, text=True)
            if r.returncode != 0:
                raise RuntimeError(f"{name}: {(r.stdout + r.stderr)[-500:]}")

        for t in names:
            tool("org.apache.kafka.tools.TopicCommand", "--create", "--topic", t, "--partitions", str(PARTITIONS))
        for t, op in acls:
            tool("org.apache.kafka.tools.AclCommand", "--add", "--allow-principal", "User:" + USER, "--operation", op, "--topic", t)

    def consume(self, topic, expected):
        """처음부터 읽는다. expected보다 많이 온 것도 보이도록 하나 더 기다리고, 모자라면 consumer가 느렸던 것과
        구분하려고 더 긴 시간으로 한 번 더 읽는다."""
        for timeout in (7000, 20000):
            r = kl.run_helper(self.kargs, self.p, ["consume", f"127.0.0.1:{self.state['plain']}", topic, "true", expected + 1, timeout], capture=True)
            if r.returncode not in (0, 3):
                raise RuntimeError("consume: " + r.stderr[-500:])
            rows = [json.loads(x) for x in r.stdout.splitlines() if x.strip()]
            if len(rows) >= expected:
                break
        return rows

    def broker_log(self, needle, since):
        with open(os.path.join(self.p["logs"], "broker.log"), encoding="utf-8", errors="replace") as f:
            f.seek(since)
            return [x for x in f if needle in x]

    def broker_log_size(self):
        return os.path.getsize(os.path.join(self.p["logs"], "broker.log"))


def free_udp():
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class Server:
    """scouter-go 한 프로세스와 그 결과."""

    def __init__(self, lab, name, listener, meta, profile, acks, security=(), password=None, conf=""):
        self.lab, self.dir = lab, os.path.join(lab.dir, "runs", f"{name}-{int(time.time() * 1000)}")
        os.makedirs(self.dir)
        port = lab.state["plain"] if listener == "plain" else lab.state["ports"][listener]
        pulse = os.path.join(self.dir, "pulse.conf")
        with open(pulse, "w") as f:
            f.write(f"ext_plugin_pulse_enable=true\next_plugin_pulse_kafka_servers=127.0.0.1:{port}\n"
                    f"ext_plugin_pulse_kafka_xlog_meta_topic={meta}\next_plugin_pulse_kafka_xlog_profile_topic={profile}\n"
                    f"plugin_pulse_kafka_topic_partition_count={PARTITIONS}\next_plugin_pulse_enable_spring_uri_filter=false\n" + conf)
        self.udp, self.tcp, self.http = free_udp(), kl.free_port(), kl.free_port()
        args = [lab.args.server or os.path.join(lab.args.bin, "scouter-go"), "--conf", "", "--db", os.path.join(self.dir, "db"),
                "--log-dir", os.path.join(self.dir, "logs"), "--plugin-dir", os.path.join(self.dir, "plugin"),
                "--udp", f"127.0.0.1:{self.udp}", "--tcp", f"127.0.0.1:{self.tcp}", "--http", f"127.0.0.1:{self.http}",
                "--pulse-conf", pulse, "--pulse-kafka-acks", str(acks), "--stats-interval", "2s", *security]
        env = {k: v for k, v in os.environ.items() if not k.startswith("SCOUTER_")}
        if password is not None:
            secret = os.path.join(self.dir, "password")
            with open(os.open(secret, os.O_WRONLY | os.O_CREAT, 0o600), "w") as f:
                f.write(password + "\n")
            args += ["--pulse-kafka-sasl-username", USER, "--pulse-kafka-sasl-password-file", secret]
        self.secrets = [x for x in (password, lab.state["password"]) if x]
        self.healths = []
        self.out_path = os.path.join(self.dir, "server.out")
        with open(self.out_path, "wb") as out:
            self.proc = subprocess.Popen(args, stdout=out, stderr=subprocess.STDOUT, cwd=self.dir, env=env)
        for _ in range(100):
            if self.proc.poll() is not None:
                raise RuntimeError("scouter-go exited: " + open(self.out_path).read()[-800:])
            if kl.port_open(self.http):
                return
            time.sleep(0.1)
        raise RuntimeError("scouter-go did not start")

    def health(self):
        raw = urllib.request.urlopen(f"http://127.0.0.1:{self.http}/health", timeout=5).read().decode()
        self.healths.append(raw)
        return json.loads(raw)["pulse"]

    def replay(self, seconds, rate=200, seed=1, wait=True):
        report = os.path.join(self.dir, f"replay-{seed}.json")
        with open(os.path.join(self.dir, f"replay-{seed}.log"), "wb") as out:
            r = subprocess.Popen([os.path.join(self.lab.args.bin, "scouter-replay"), "--server-udp", f"127.0.0.1:{self.udp}",
                                  "--server-tcp", f"127.0.0.1:{self.tcp}", "--rate", str(rate), "--duration", f"{seconds}s", "--objects", "10",
                                  "--seed", str(seed), "--query-concurrency", "1", "--work-dir", os.path.join(self.dir, f"replay-{seed}"),
                                  "--report", report], stdout=out, stderr=subprocess.STDOUT)
        self.last_replay = (r, report)
        if wait:
            return self.replay_result()

    def replay_result(self):
        """Scouter 수집·저장: 보낸 XLog가 모두 조회되면 종료 코드 0이다."""
        r, report = self.last_replay
        return {"exit": r.wait(120), "report": report}

    def stop(self):
        """남은 전송을 기다린 뒤 종료하고 마지막 통계를 돌려준다."""
        deadline = time.time() + 15
        while time.time() < deadline and self.health()["kafka"]["Pending"]:
            time.sleep(0.3)
        self.proc.send_signal(signal.SIGTERM)
        code = self.proc.wait(60)
        text = open(self.out_path, encoding="utf-8", errors="replace").read()
        for root, _, files in os.walk(os.path.join(self.dir, "logs")):
            text += "".join(open(os.path.join(root, f), encoding="utf-8", errors="replace").read() for f in files)
        kafka = dict(re.findall(r"(\w+):(\d+)", re.search(r"kafka=\{([^}]*)\}", text).group(1)))
        pulse = dict(re.findall(r"(\w+):(\d+)", re.search(r"pulse=\{(.*?)\} kafka=", text).group(1)))
        self.text = text
        return {"exit": code, **{k: int(kafka[k]) for k in ("Enqueued", "SentRecords", "Failed", "Dropped", "MetadataRefreshes", "MetadataFailures", "Reconnects")},
                "abandoned": int(re.search(r"kafkaAbandoned=(\d+)", text).group(1)),
                "sinkErrors": int(re.search(r"pulseSinkErrors=(\d+)", text).group(1)),
                "secret_seen": any(s in x for s in self.secrets for x in [text, *self.healths]),
                "pulse": {k: int(v) for k, v in pulse.items() if v != "0"}}

    def errors(self):
        """로그에 나온 Kafka 오류의 종류(포트는 가린다)와 횟수."""
        found = {}
        for line in self.text.splitlines():
            m = re.search(r"pulse kafka (\S+) txid=0: (.*)", line)
            if m:
                key = m.group(1) + " " + re.sub(r"127\.0\.0\.1:\d+", "<addr>", m.group(2))
                found[key] = found.get(key, 0) + 1
        return found


def check_records(rows):
    """key = traceId이고 중복이 없는지 본다."""
    ids = set()
    for r in rows:
        key = int.from_bytes(bytes.fromhex(r["key_hex"]), "big", signed=True)
        if json.loads(bytes.fromhex(r["value_hex"]))["traceId"] != key or [h["key"] for h in r["headers"]] != ["apm_type", "xlog_serializer_version", "xlog_application"]:
            return -1
        ids.add(key)
    return len(ids)


class Scenarios:
    def __init__(self, lab):
        self.lab = lab
        self.tls = ["--pulse-kafka-tls", "--pulse-kafka-tls-ca-file", os.path.join(lab.dir, "ca.pem")]
        self.password = lab.state["password"]

    def pair(self, name, meta=("Write",), profile=("Write",)):
        run = f"{name}-{int(time.time())}"
        names = run + "-meta", run + "-profile"
        self.lab.topics(names, [(names[0], op) for op in meta] + [(names[1], op) for op in profile])
        return names

    def matched(self, name, listener, acks, security, password, bursts=((10, 0),), during=None, conf=""):
        """전송·소비 건수가 같아야 하는 실행."""
        meta, profile = self.pair(name)
        s = Server(self.lab, name, listener, meta, profile, acks, security, password, conf)
        replays = []
        try:
            for i, (seconds, gap) in enumerate(bursts):
                s.replay(seconds, seed=i + 1, wait=False)
                if during:
                    during(s)
                replays.append(s.replay_result()["exit"])
                time.sleep(gap)
            stats = s.stop()
        finally:
            kill(s)
        profile_count = stats["pulse"].get("Enqueued", 0)  # pulse=의 뒤쪽 값은 profile dispatcher다
        rows = self.lab.consume(meta, stats["Enqueued"] - profile_count)
        profiles = self.lab.consume(profile, profile_count)
        consumed = len(rows) + len(profiles)
        return {"acks": acks, "replay_exit": replays, "stats": stats, "consumed_meta": len(rows), "consumed_profile": len(profiles),
                "distinct_meta": check_records(rows), "errors": s.errors(),
                "ok": stats["exit"] == 0 and not any(replays) and stats["Failed"] == 0 and not stats["secret_seen"]
                and consumed == stats["Enqueued"] == stats["SentRecords"] > 0 and check_records(rows) == len(rows)}

    # ---- 시나리오

    def bytes(self):
        """scram/tls/both x acks 0/1: Go가 보낸 partition·key·value·header가 Java consumer가 읽은 것과 같다."""
        out = []
        for listener in ("scram", "tls", "both"):
            for acks in (0, 1):
                topic = f"bytes-{listener}-{acks}-{int(time.time())}"
                self.lab.topics([topic], [(topic, "Write")])
                expect, actual = (os.path.join(self.lab.dir, topic + x) for x in (".expect", ".actual"))
                env = {**os.environ, "SCOUTER_KAFKA_SECURE_BOOTSTRAP": f"127.0.0.1:{self.lab.state['ports'][listener]}",
                       "SCOUTER_KAFKA_ACKS": str(acks), "SCOUTER_KAFKA_TOPIC": topic, "SCOUTER_KAFKA_EXPECT_OUT": expect}
                if listener != "scram":
                    env["SCOUTER_KAFKA_SECURE_CA"] = os.path.join(self.lab.dir, "ca.pem")
                if listener != "tls":
                    env["SCOUTER_KAFKA_SECURE_USER"], env["SCOUTER_KAFKA_SECURE_PASSWORD"] = USER, self.password
                r = subprocess.run([os.path.join(self.lab.args.bin, "kafka.test"), "-test.run", "^TestRealBrokerSecureProduce$", "-test.v"],
                                   env=env, capture_output=True, text=True, cwd=self.lab.dir)
                rows = self.lab.consume(topic, 300)
                with open(actual, "w") as f:
                    f.writelines(json.dumps(x) + "\n" for x in rows)
                same = subprocess.run([sys.executable, os.path.join(HERE, "kafka-local.py"), "compare", "--expect", expect, "--actual", actual],
                                      capture_output=True, text=True)
                out.append({"listener": listener, "acks": acks, "go": "--- PASS: TestRealBrokerSecureProduce" in r.stdout, "consumed": len(rows),
                            "same_bytes": same.returncode == 0, **({} if r.returncode == 0 else {"output": r.stdout[-500:]})})
        return {"cases": out, "ok": all(c["go"] and c["same_bytes"] and c["consumed"] == 300 for c in out)}

    def plain(self):
        return self.matched("plain", "plain", 0, [], None)

    def scram(self):
        return self.matched("scram", "scram", 1, [], self.password)

    def tls_only(self):
        return self.matched("tls", "tls", 0, self.tls, None)

    def both(self):
        return self.matched("both", "both", 0, self.tls, self.password)

    def reauth0(self, acks=0):
        """5초 수명의 연결로 계속 보내고, 수명보다 길게 쉰 뒤 다시 보낸다."""
        r = self.matched("reauth", "reauth", acks, self.tls, self.password, bursts=((20, 7), (6, 0)))
        r["ok"] = r["ok"] and r["stats"]["Reconnects"] >= 5
        return r

    def reauth1(self):
        return self.reauth0(1)

    def refused(self, name, listener, security, password, want, seconds=10):
        """전송 0건이고 그동안 수집·저장은 정상이어야 하는 실행."""
        meta, profile = self.pair(name)
        since = self.lab.broker_log_size()
        s = Server(self.lab, name, listener, meta, profile, 0, security, password)
        try:
            replay = s.replay(seconds)["exit"]
            live = s.health()["kafka"]
            stats = s.stop()
        finally:
            kill(s)
        rows = len(self.lab.consume(meta, 0)) + len(self.lab.consume(profile, 0))
        stamps = [time.mktime(time.strptime(x[1:20], "%Y-%m-%d %H:%M:%S")) + int(x[21:24]) / 1000
                  for x in self.lab.broker_log("ailed authentication", since)]
        gaps = [round(b - a, 2) for a, b in zip(stamps, stamps[1:])]
        errors = s.errors()
        return {"replay_exit": replay, "live_failed": live["Failed"], "stats": stats, "consumed": rows, "errors": errors,
                "broker_refusals": len(stamps), "gaps_s": gaps[:8], "max_gap_s": max(gaps, default=None), "last_gap_s": gaps[-1] if gaps else None,
                "ok": replay == 0 and rows == 0 and stats["SentRecords"] == 0 and live["Failed"] > 0 and not stats["secret_seen"]
                and stats["Failed"] + stats["abandoned"] == stats["Enqueued"] and any(want in e for e in errors)}

    def wrong_password(self):
        return self.refused("wrongpw", "both", self.tls, "wrong-" + secrets.token_urlsafe(12), "SASL_AUTHENTICATION_FAILED")

    def wrong_ca(self):
        return self.refused("wrongca", "tls", ["--pulse-kafka-tls", "--pulse-kafka-tls-ca-file", os.path.join(self.lab.dir, "other-ca.pem")], None, "unknown authority")

    def wrong_host(self):
        return self.refused("wronghost", "badhost", self.tls, None, "cannot validate certificate for")

    def tls_to_plain(self):
        """TLS를 켰는데 broker가 평문이어도 평문으로 되돌아가지 않는다."""
        return self.refused("tlstoplain", "plain", self.tls, None, "tls")

    def denied(self, name, acks, meta_ops):
        """meta topic만 권한이 부족하고 profile topic은 쓸 수 있다."""
        meta, profile = self.pair(name, meta=meta_ops)
        s = Server(self.lab, name, "both", meta, profile, acks, self.tls, self.password)
        try:
            began = time.time()
            a = s.health()["kafka"]
            s.replay(10, wait=False)
            time.sleep(8)
            b, seconds = s.health()["kafka"], time.time() - began
            replay = s.replay_result()["exit"]
            stats = s.stop()
        finally:
            kill(s)
        p = stats["pulse"]
        rows = len(self.lab.consume(meta, 0))
        profiles = len(self.lab.consume(profile, p["Enqueued"]))
        return {"acks": acks, "meta_acl": list(meta_ops), "replay_exit": replay, "stats": stats, "consumed_meta": rows, "consumed_profile": profiles,
                "sent_but_not_stored": stats["SentRecords"] - rows - profiles,
                "worker_logins_per_s": round((b["Reconnects"] - a["Reconnects"]) / seconds, 1),
                "metadata_logins_per_s": round((b["MetadataRefreshes"] - a["MetadataRefreshes"]) / seconds, 1),
                "errors": s.errors(), "pulse": p, "ok": replay == 0 and rows == 0 and stats["exit"] == 0}

    def denied_all_acks0(self):
        return self.denied("deny-all-0", 0, ())

    def denied_all_acks1(self):
        return self.denied("deny-all-1", 1, ())

    def denied_write_acks0(self):
        return self.denied("deny-write-0", 0, ("Describe",))

    def denied_write_acks1(self):
        return self.denied("deny-write-1", 1, ("Describe",))

    def few_partitions(self):
        """topic의 실제 partition(3)이 설정(5)보다 적다. 없는 partition의 record는 Failed이고 나머지는 도착한다."""
        meta, profile = self.pair("fewpart")
        s = Server(self.lab, "fewpart", "both", meta, profile, 1, self.tls, self.password, "plugin_pulse_kafka_topic_partition_count=5\n")
        try:
            began = time.time()
            s.replay(10, wait=False)
            time.sleep(8)
            live, seconds = s.health()["kafka"], time.time() - began
            replay = s.replay_result()["exit"]
            stats = s.stop()
        finally:
            kill(s)
        got = len(self.lab.consume(meta, 0)) + len(self.lab.consume(profile, 0))
        if got < stats["SentRecords"]:
            got = len(self.lab.consume(meta, 10000)) + len(self.lab.consume(profile, 10000))
        return {"replay_exit": replay, "stats": stats, "consumed": got, "worker_logins_per_s": round(live["Reconnects"] / seconds, 1),
                "metadata_logins_per_s": round(live["MetadataRefreshes"] / seconds, 1), "errors": s.errors(),
                "ok": replay == 0 and got == stats["SentRecords"] and stats["Failed"] > 0 < stats["SentRecords"] and stats["SentRecords"] + stats["Failed"] == stats["Enqueued"]}

    def watch_recovery(self, server, times):
        """listener가 열린 때부터 전송 건수가 처음 늘 때까지."""
        port, sent = self.lab.state["ports"]["both"], server.health()["kafka"]["SentRecords"]
        deadline = time.time() + 60
        while time.time() < deadline and not kl.port_open(port):
            time.sleep(0.02)
        opened = time.time()
        while time.time() < deadline:
            if server.health()["kafka"]["SentRecords"] > sent:
                times["recovery_s"] = round(time.time() - opened, 2)
                return
            time.sleep(0.02)

    def broker_restart(self):
        """TLS+SCRAM으로 보내는 중 broker를 다시 띄운다. 끊긴 동안은 잃을 수 있고, 그 뒤 새 전송은 모두 도착해야 한다."""
        meta, profile = self.pair("restart")
        s = Server(self.lab, "restart", "both", meta, profile, 1, self.tls, self.password)
        try:
            s.replay(30, seed=1, wait=False)
            time.sleep(4)
            self.lab.stop_broker()
            time.sleep(3)
            down = s.health()["kafka"]
            watch = threading.Thread(target=self.watch_recovery, args=(s, times := {}))
            watch.start()
            self.lab.start_broker()
            watch.join()
            first = s.replay_result()["exit"]
            while s.health()["kafka"]["Pending"]:
                time.sleep(0.3)
            before = s.health()["kafka"]
            second = s.replay(5, seed=2)["exit"]
            stats = s.stop()
        finally:
            kill(s)
        got = sum(len(self.lab.consume(t, n)) for t, n in ((meta, stats["Enqueued"] - stats["pulse"]["Enqueued"]), (profile, stats["pulse"]["Enqueued"])))
        return {**times, "replay_exit": [first, second], "failed_while_down": down["Failed"], "failed_after_recovery": stats["Failed"] - before["Failed"],
                "sent_after_recovery": stats["SentRecords"] - before["SentRecords"], "stats": stats, "consumed": got, "errors": s.errors(),
                "ok": first == second == 0 and stats["Failed"] == before["Failed"] and stats["SentRecords"] > before["SentRecords"] and got >= stats["SentRecords"]}


def kill(server):
    for proc in (server.proc, getattr(server, "last_replay", (None,))[0]):
        if proc and proc.poll() is None:
            proc.kill()
            proc.wait()


ALL = ["bytes", "plain", "scram", "tls_only", "both", "reauth0", "reauth1", "wrong_password", "wrong_ca", "wrong_host", "tls_to_plain",
       "denied_all_acks0", "denied_all_acks1", "denied_write_acks0", "denied_write_acks1", "few_partitions", "broker_restart"]


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--dir", required=True)
    ap.add_argument("--java-home")
    ap.add_argument("--kafka-home", help="풀어 둔 Kafka 4.0 배포본 (기본: KAFKA_LOCAL_HOME)")
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("up")
    sub.add_parser("down")
    r = sub.add_parser("run")
    r.add_argument("--bin", required=True)
    r.add_argument("--server", help="scouter-go 대신 쓸 실행 파일")
    r.add_argument("scenario", nargs="*", metavar="SCENARIO", help=" ".join(ALL))
    args = ap.parse_args()
    lab = Lab(args)
    if args.cmd == "up":
        lab.up()
        print(json.dumps({"up": True, "pid": int(open(lab.p["pid"]).read())}))
        return
    if args.cmd == "down":
        lab.stop_broker()
        return
    args.bin = os.path.abspath(args.bin)
    unknown = set(args.scenario) - set(ALL)
    if unknown:
        ap.error(f"unknown scenario {sorted(unknown)}")
    failed = False
    for name in args.scenario or ALL:
        result = getattr(Scenarios(lab), name)()
        failed |= not result["ok"]
        print(json.dumps({"scenario": name, **result}, ensure_ascii=False), flush=True)
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
