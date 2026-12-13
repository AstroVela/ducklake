#!/usr/bin/env python3
"""Two-host HTTPS MinIO acceptance for the production Vortex range transport on Linux."""

import argparse
from contextlib import closing, nullcontext
import hashlib
import ipaddress
import json
import os
from pathlib import Path
import re
import shutil
import signal
import socket
import stat
import struct
import sys
from tempfile import TemporaryDirectory
from time import monotonic, monotonic_ns, process_time_ns, sleep, time
from unittest.mock import patch

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

from test_vane_vortex_s3_qualification import (
    allow, expect_certificate_error, expect_denied, policy, qualification_environment, sts_config,
)
from test_vane_vortex_s3_cache_workload import failure_details, nearest_rank
import vortex_cold_profile as cold
from vortex_remote_backend import (
    MAX_RANGE_BYTES, MAX_TCP_MSS, MIB, MIN_TCP_MSS, ContractError, S3Objects, dispatch, require, s3_client_config,
)
from vortex_remote_services import MINIO_SHA, Services, client, explicit_endpoint_config, fixed_sdk_session


SIZES = {"source": 1637928, "index": 18296832}
PREFIX = "vortex-range-peer/"
REGION = "us-east-1"
SESSION_SECONDS = 1800
SLOW_NS = 200_000_000
EXTENTS = (("ranked_take", "source", 1282048, 286720), ("base_rescore", "source", 16384, 520192))
NETWORKS = tuple(ipaddress.ip_network(net) for net in ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16", "192.0.2.0/24"))
STOP_SIGNALS = (signal.SIGTERM, signal.SIGINT, signal.SIGHUP)


def endpoint(address, port):
    require(type(address) is str, "PEER_PRIVATE_ADDRESS")
    ip = ipaddress.IPv4Address(address)
    require(str(ip) == address and any(ip in net for net in NETWORKS), "PEER_PRIVATE_ADDRESS")
    require(type(port) is int and 1024 <= port <= 65535, "PEER_BAD_PORT")
    return f"https://{ip}:{port}"


def payloads():
    # Match the two SIFT-Small object lengths without transferring user data.
    return {role: hashlib.shake_256((PREFIX + role).encode()).digest(size) for role, size in SIZES.items()}


class PeerServer(Services):
    """Only the disposable, hash-verified MinIO half of the local fixture."""

    isolate_process_group = True

    def __init__(self, args, report):
        self.report = report
        self.stopped = False
        endpoint(args.address, args.port)
        super().__init__(args.output_dir / "service", None, args.minio, args.output_dir / "objects",
                         s3_tls=True, private_socket=True)
        self.s3_host, self.s3_port = args.address, args.port
        self.env.update(MINIO_BROWSER="off", GOMAXPROCS="1")

    def __enter__(self):
        self.root.mkdir(mode=0o700)
        return self.enter_minio()

    def stage(self, name):
        self.report["stage"] = name
        require(not self.stopped, "PEER_CANCELLED")

    def prepare_minio(self):
        self.stage("verify_minio")
        super().prepare_minio()

    def start_s3(self):
        self.stage("start_minio")
        super().start_s3()
        self.stage("create_bucket")

    def spawn(self, *args, **kwargs):
        # Popen can be interrupted after fork but before the fixture owns
        # the process handle. Defer just this alarm until registration.
        expired = False

        def expire(*_):
            nonlocal expired
            expired = True

        previous = signal.signal(signal.SIGALRM, expire)
        try:
            child = super().spawn(*args, **kwargs)
        finally:
            signal.signal(signal.SIGALRM, previous)
        require(not expired, "PEER_DEADLINE")
        require(not self.stopped, "PEER_CANCELLED")
        return child

    def __exit__(self, *args):
        # A startup timeout must not interrupt the bounded process shutdown.
        signal.alarm(0)
        try:
            super().__exit__(*args)
        finally:
            if self.process_exit_observations:
                self.report["minio_exit_code"] = self.process_exit_observations[0].get("exit_code")
        # Only after the owned process has stopped. Includes its private TLS key.
        shutil.rmtree(self.root)


def prepare_session(server):
    server.stage("certificate")
    with patch.dict(os.environ):
        os.environ.pop("SSL_CERT_FILE", None)
        expect_certificate_error(server.endpoint + "/minio/health/ready")
    objects = {}
    grants = []
    store = S3Objects(server.root_client, server.bucket, PREFIX)
    for role, data in payloads().items():
        server.stage("publish_" + role)
        key = PREFIX + role
        headers = dispatch(store.ticket(key, data=data, condition="*"), data)
        version = headers["x-amz-version-id"]
        require(version and version != "null", "PEER_MISSING_VERSION")
        objects[role] = {"version": version, "etag": headers["etag"]}
        grants.append(allow(
            ["s3:GetObjectVersion"], [f"arn:aws:s3:::{server.bucket}/{key}"],
            Condition={"StringEquals": {"s3:versionid": version}},
        ))
    server.stage("issue_session")
    admin = fixed_sdk_session(REGION, {
        "aws_access_key_id": "r6-admin", "aws_secret_access_key": server.secret,
    })
    with closing(admin.client(
        "sts", endpoint_url=server.endpoint, verify=str(server.s3_ca),
        config=explicit_endpoint_config(sts_config()),
    )) as sts:
        issued = sts.assume_role(
            RoleArn="arn:aws:iam::000000000000:role/vortex-range-peer", RoleSessionName="vortex-range-peer",
            Policy=json.dumps(policy(grants), separators=(",", ":")), DurationSeconds=SESSION_SECONDS,
        )["Credentials"]

    def denied(stage, operation, **params):
        # MinIO can retire a socket after a 403. Keep each negative control
        # independent, with one attempt, before opening any measured connection.
        server.stage(stage)
        with closing(client(
            server.endpoint, issued["AccessKeyId"], issued["SecretAccessKey"],
            session_token=issued["SessionToken"], verify=str(server.s3_ca),
        )) as reader:
            expect_denied(getattr(reader, operation), Bucket=server.bucket, Key=PREFIX + "source", **params)

    denied("deny_current", "get_object")
    denied("deny_version", "get_object", VersionId=objects["index"]["version"])
    denied("deny_put", "put_object", Body=b"denied")
    denied("deny_delete", "delete_object", VersionId=objects["source"]["version"])
    return {
        "schema": 1, "address": server.s3_host, "port": server.s3_port, "bucket": server.bucket,
        "certificate": server.s3_ca.read_text(), "minio_sha256": server.minio_sha256,
        "objects": objects, "expires": int(issued["Expiration"].timestamp()),
        "access": issued["AccessKeyId"], "secret": issued["SecretAccessKey"], "token": issued["SessionToken"],
    }


def serve(args, report):
    server = PeerServer(args, report)

    def stop(*_):
        server.stopped = True

    # MinIO is in its own session. A remote terminal hangup must still stop it.
    for sig in STOP_SIGNALS:
        signal.signal(sig, stop)
    signal.signal(signal.SIGALRM, cancel)
    signal.alarm(55)
    path = args.output_dir / "session.json"
    with server, closing(server.root_client), patch.dict(os.environ, {"SSL_CERT_FILE": str(server.s3_ca)}):
        session = prepare_session(server)
        signal.alarm(0)
        report["minio_sha256"] = server.minio_sha256
        report["certificate_sha256"] = hashlib.sha256(session["certificate"].encode()).hexdigest()
        report["untrusted_certificate"] = "rejected"
        report["read_only_controls"] = "passed"
        server.stage("serving")
        try:
            # The only transferable file contains version-scoped temporary credentials.
            tmp = path.with_suffix(".tmp")
            with tmp.open("x") as f:
                os.fchmod(f.fileno(), 0o600)
                json.dump(session, f)
            require(not server.stopped and server.s3.poll() is None, "PEER_SERVER_EXIT")
            tmp.rename(path)
            print("MinIO ready. Private session.json expires within 30 minutes.", flush=True)
            until = monotonic() + max(0, session["expires"] - time())
            while monotonic() < until and not server.stopped:
                require(server.s3.poll() is None, "PEER_SERVER_EXIT")
                sleep(0.25)
        finally:
            path.unlink(missing_ok=True)
            path.with_suffix(".tmp").unlink(missing_ok=True)
    exit_info, = server.process_exit_observations
    require(exit_info["before_stop"] is None and exit_info["exit_code"] == 0, "PEER_UNCLEAN_EXIT")


def read_session(path):
    fd = os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
    with os.fdopen(fd, "rb") as f:
        info = os.fstat(fd)
        require(stat.S_ISREG(info.st_mode) and info.st_uid == os.geteuid() and not info.st_mode & 0o077,
                "PEER_PRIVATE_SESSION_REQUIRED")
        raw = f.read(65537)
    require(len(raw) <= 65536, "PEER_SESSION_BUDGET")
    s = json.loads(raw)
    require(type(s["schema"]) is int and s["schema"] == 1 and s["minio_sha256"] == MINIO_SHA,
            "PEER_SESSION_IDENTITY")
    endpoint(s["address"], s["port"])
    require(re.fullmatch("vortex-r6-[0-9a-f]{16}", s["bucket"]), "PEER_BUCKET")
    require(type(s["expires"]) is int and 0 < s["expires"] - time() <= SESSION_SECONDS + 60, "PEER_EXPIRED")
    require(all(type(s[k]) is str and s[k] for k in ("access", "secret", "token")), "PEER_SESSION_FIELDS")
    require(s["certificate"].startswith("-----BEGIN CERTIFICATE-----"), "PEER_CERTIFICATE")
    require(set(s["objects"]) == set(SIZES), "PEER_OBJECTS")
    for item in s["objects"].values():
        require(re.fullmatch("[0-9a-f-]{36}", item["version"]) and re.fullmatch('"[0-9a-f]{32}"', item["etag"]),
                "PEER_OBJECT_IDENTITY")
    return s


def trace_groups(path):
    with path.open("rb") as f:
        raw = f.read(16 * MIB + 1)
    require(len(raw) <= 16 * MIB, "PEER_TRACE_SIZE")
    report = json.loads(raw)
    n = report["query_count"]
    require(type(report["schema"]) is int and report["schema"] == 1 and report["status"] == "passed"
            and type(n) is int and n in (8, 16, 32, 64, 100) and len(report["pairs"]) == n
            and type(report["completed_pairs"]) is int and report["completed_pairs"] == n
            and report["origin_accounting"]["passed"] is True, "PEER_TRACE_INCOMPLETE")
    snap = report["snapshot"]
    require(snap["base_source_bytes"] == SIZES["source"] and snap["index_bundle_bytes"] == SIZES["index"],
            "PEER_TRACE_LAYOUT")
    groups = []
    for i, pair in enumerate(report["pairs"]):
        sample = pair["cold"]
        reads = sample["cold_ranges"]
        require(type(pair["query_id"]) is int and pair["query_id"] == i and pair["state"] == "complete"
                and sample["response_complete"] is True and type(reads) is list
                and all(type(sample[k]) is int for k in ("s3_range_get_attempts", "s3_range_gets", "s3_bytes"))
                and 0 < len(reads) <= 128 and len(reads) == sample["s3_range_get_attempts"] == sample["s3_range_gets"],
                "PEER_TRACE_GROUP")
        group = []
        for row in reads:
            stage, role, offset, length = (row[k] for k in ("stage", "role", "offset", "length"))
            require(stage in ("base_index_open", "base_predicate", "spfresh_search", "base_rescore", "ranked_take")
                    and role in SIZES and type(offset) is int and type(length) is int
                    and 0 <= offset and 0 < length <= MAX_RANGE_BYTES and offset + length <= SIZES[role],
                    "PEER_TRACE_RANGE")
            group.append((stage, role, offset, length))
        require(sum(r[3] for r in group) == sample["s3_bytes"] <= 8 * MIB, "PEER_TRACE_BYTES")
        for role in SIZES:
            sizes = [r[3] for r in group if r[1] == role]
            require(sample["by_role"][role] == dict(requests=len(sizes), bytes=sum(sizes)), "PEER_TRACE_ROLE")
        groups.append(group)
    return groups


def plan(groups, reverse):
    for number in (reversed(range(len(groups))) if reverse else range(len(groups))):
        order = "AB" if (number % 4 in (0, 3)) != reverse else "BA"
        for arm in order:
            yield number, arm, groups[number]


def tcp_sample(sock):
    # Linux UAPI tcp_info, tcpi_pmtu at 60, tcpi_rtt at 68 and tcpi_advmss at 84.
    info = sock.getsockopt(socket.IPPROTO_TCP, socket.TCP_INFO, 88)
    mtu, rtt, advmss = struct.unpack_from("=I4xI12xI", info, 60)
    return dict(path_mtu=mtu, rtt_us=rtt, advertised_mss=advmss,
                send_mss=sock.getsockopt(socket.IPPROTO_TCP, socket.TCP_MAXSEG))


def measure(store, objects, data, group, profile, position):
    reads = []
    with closing(store.range_connection()) as transport:
        first = None
        start = monotonic_ns()
        cpu = process_time_ns()
        for i, (stage, role, offset, length) in enumerate(group):
            position["read"] = i
            obj = objects[role]
            timing = {}
            with cold.observe(transport, timing) if profile else nullcontext():
                before = monotonic_ns()
                result = store.read_range_once(
                    PREFIX + role, obj["version"], obj["etag"], SIZES[role], offset, length, connection=transport,
                )
                elapsed = monotonic_ns() - before
            require(result == data[role][offset:offset + length], "PEER_BODY_CHANGED")
            conn = transport._connection
            require(conn is not None and conn.sock is not None, "PEER_CONNECTION_CLOSED")
            if first is None:
                first = conn.sock
            require(conn.sock is first, "PEER_UNEXPECTED_RECONNECT")
            row = dict(stage=stage, role=role, offset=offset, length=length, get_ns=elapsed)
            if profile:
                row.update(body_ns=timing["body_ns"], headers_ns=timing["headers_ns"])
            reads.append(row)
        cpu = process_time_ns() - cpu
        wall = monotonic_ns() - start
        tcp = tcp_sample(first)
        require(tcp["advertised_mss"] > 0 and tcp["send_mss"] > 0, "PEER_INVALID_TCP_INFO")
        require(store.range_mss_bytes is None or tcp["advertised_mss"] <= store.range_mss_bytes,
                "PEER_MSS_NOT_APPLIED")
        return dict(wall_ns=wall, cpu_ns=cpu, tcp=tcp, reads=reads)


def distribution(ns):
    return dict(p50_ns=nearest_rank(ns, 50), p95_ns=nearest_rank(ns, 95), p99_ns=nearest_rank(ns, 99),
                max_ns=max(ns), waits_200ms=sum(n >= SLOW_NS for n in ns))


def summarize(samples, profile):
    reads = [r for s in samples for r in s["reads"]]
    size = sum(r["length"] for r in reads)
    wall, cpu = (sum(s[field] for s in samples) for field in ("wall_ns", "cpu_ns"))
    result = dict(gets=len(reads), bytes=size, wall_ns=wall, cpu_ns=cpu,
                  get=distribution([r["get_ns"] for r in reads]),
                  advertised_mss=sorted({s["tcp"]["advertised_mss"] for s in samples}),
                  send_mss=sorted({s["tcp"]["send_mss"] for s in samples}),
                  path_mtu=sorted({s["tcp"]["path_mtu"] for s in samples}),
                  median_rtt_us=nearest_rank([s["tcp"]["rtt_us"] for s in samples], 50))
    if profile:
        result["body"] = distribution([r["body_ns"] for r in reads])
    else:
        result.update(mib_per_s=size / MIB * 1e9 / wall, cpu_ms_per_mib=cpu / 1e6 * MIB / size)
    return result


def run(args, report):
    report["stage"] = "session"
    session = read_session(args.session_file)
    report["stage"] = "plan"
    require(MIN_TCP_MSS <= args.candidate_mss <= MAX_TCP_MSS, "BAD_RANGE_TCP_MSS")
    groups = (trace_groups(args.trace) if args.trace else
              [[EXTENTS[(i + j) % 2] for j in range(64)] for i in range(args.groups)])
    report.update(
        stage="client", profile_body=args.profile_body, candidate_mss=args.candidate_mss,
        plan_sha256=hashlib.sha256(json.dumps(groups, separators=(",", ":")).encode()).hexdigest(),
        certificate_sha256=hashlib.sha256(session["certificate"].encode()).hexdigest(),
        minio_sha256=session["minio_sha256"], rounds=[],
    )
    data = payloads()
    sdk = fixed_sdk_session(REGION, {
        "aws_access_key_id": session["access"], "aws_secret_access_key": session["secret"],
        "aws_session_token": session["token"],
    })
    with TemporaryDirectory(dir=args.output_dir) as tmp:
        cert = Path(tmp) / "ca.pem"
        cert.write_text(session["certificate"])
        with closing(sdk.client(
            "s3", endpoint_url=endpoint(session["address"], session["port"]), verify=str(cert),
            config=explicit_endpoint_config(s3_client_config()),
        )) as client, patch.dict(os.environ, {"SSL_CERT_FILE": str(cert), "SSL_CERT_DIR": tmp}):
            stores = {k: S3Objects(client, session["bucket"], PREFIX, range_mss_bytes=mss)
                      for k, mss in (("A", None), ("B", args.candidate_mss))}
            for reverse in (False, True):
                samples = []
                current = {"reverse": reverse, "samples": samples}
                report["rounds"].append(current)
                for number, arm, group in plan(groups, reverse):
                    report["pending"] = dict(id=number, arm=arm, reverse=reverse)
                    require(time() < session["expires"], "PEER_EXPIRED")
                    sample = measure(stores[arm], session["objects"], data, group, args.profile_body, report["pending"])
                    samples.append(dict(id=number, arm=arm, **sample))
                    del report["pending"]
                current["summary"] = {
                    arm: summarize([s for s in samples if s["arm"] == arm], args.profile_body) for arm in "AB"
                }


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_subparsers(dest="mode", required=True)
    server = modes.add_parser("serve")
    server.add_argument("--minio", type=Path, required=True)
    server.add_argument("--address", required=True, help="Private IPv4 address on the dedicated test host")
    server.add_argument("--port", type=int, default=9000)
    client = modes.add_parser("run")
    client.add_argument("--session-file", type=Path, required=True)
    workload = client.add_mutually_exclusive_group()
    workload.add_argument("--groups", type=int, choices=(4, 8, 16, 32), default=32)
    workload.add_argument("--trace", type=Path, help="Replay cold ranges from a profiled SQL workload report")
    client.add_argument("--profile-body", action="store_true", help="Diagnostic pass only, omit throughput")
    client.add_argument("--candidate-mss", type=int, default=1460,
                        help=f"Arm B TCP_MAXSEG in bytes ({MIN_TCP_MSS}..{MAX_TCP_MSS}, default 1460)")
    for command in (server, client):
        command.add_argument("--output-dir", type=Path, required=True)
    return parser.parse_args()


def cancel(signum, _):
    for sig in STOP_SIGNALS:
        signal.signal(sig, signal.SIG_IGN)
    signal.alarm(0)
    raise ContractError("PEER_DEADLINE" if signum == signal.SIGALRM else "PEER_CANCELLED")


def peer_failure(stage, error):
    details = failure_details(stage, error)
    codes = {
        "Expected bounded regular MinIO executable": "PEER_MINIO_BAD_INPUT",
        "MinIO executable grew during copy": "PEER_MINIO_INPUT_CHANGED",
        "Test service executable differs from repository pin": "PEER_MINIO_PIN_MISMATCH",
        "Owned test service exited before readiness": "PEER_MINIO_EARLY_EXIT",
        "Owned test service readiness deadline exceeded": "PEER_MINIO_READY_TIMEOUT",
    }
    if isinstance(error, AssertionError) and str(error) in codes:
        details["check"] = codes[str(error)]
    return details


def main():
    args = parse_args()
    os.umask(0o077)
    report = dict(schema=1, mode=args.mode, status="failed", stage="setup", cpus=sorted(os.sched_getaffinity(0)))
    try:
        args.output_dir.mkdir(mode=0o700)
    except OSError:
        raise SystemExit("A fresh output directory is required") from None
    try:
        require(len(report["cpus"]) == 1, "PEER_ONE_CPU_PER_SIDE")
        with qualification_environment():
            try:
                if args.mode == "serve":
                    serve(args, report)
                else:
                    for sig in (*STOP_SIGNALS, signal.SIGALRM):
                        signal.signal(sig, cancel)
                    signal.alarm(SESSION_SECONDS)
                    run(args, report)
            finally:
                signal.alarm(0)
        report.update(status="passed", stage="complete")
    except Exception as error:
        report["failure"] = peer_failure(report["stage"], error)
    finally:
        (args.output_dir / "report.json").write_text(json.dumps(report, indent=2) + "\n")
    if report["status"] != "passed":
        raise SystemExit(json.dumps(report.get("failure", {})))
    print(json.dumps({"status": "passed", "mode": args.mode}))


if __name__ == "__main__":
    main()
