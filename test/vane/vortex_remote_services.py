"""Owned, disposable PostgreSQL and MinIO processes for R6 conformance tests."""

import hashlib
import os
from pathlib import Path
import secrets
import shutil
import socket
import ssl
import subprocess
import sys
import time
import urllib.request

import boto3
import psycopg
from botocore.config import Config
# Standalone component fixtures also load this module by file location under
# python -I. Resolve the same production SDK contract in either invocation.
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
from vortex_remote_backend import pin_s3_region, pinned_sdk_core

MINIO_SHA = "7c5bd8512c6e966455b1d198209358b2d191c77a83ab377c4073281065fb855f"


def port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def wait_ready(check, process, seconds=30):
    deadline = time.monotonic() + seconds
    while True:
        if process.poll() is not None:
            raise AssertionError("Owned test service exited before readiness")
        try:
            if check():
                return
        except (OSError, psycopg.OperationalError):
            pass
        if time.monotonic() >= deadline:
            raise AssertionError("Owned test service readiness deadline exceeded")
        time.sleep(0.05)


def fixed_sdk_session(region, credentials):
    """Explicit test credentials, bundled service models, no ambient providers.

    Both the local services and AWS qualification use this constructor.
    Caller identity verification and subsequent requests use the same
    non-refreshing credential session. Local jobs do not emit cloud metrics.
    """
    core = pinned_sdk_core()
    config = core.get_component("config_store")
    for name, value in (
        ("profile", None), ("config_file", os.devnull),
        ("credentials_file", os.devnull), ("defaults_mode", "standard"),
    ):
        config.set_config_variable(name, value)
    return boto3.Session(botocore_session=core, region_name=region, **credentials)


def explicit_endpoint_config(config):
    return config.merge(Config(
        proxies={}, use_dualstack_endpoint=False, use_fips_endpoint=False,
        defaults_mode="standard", account_id_endpoint_mode="disabled",
        ignore_configured_endpoint_urls=True,
    ))


def client(endpoint, access, secret, *, session_token=None, verify=None):
    session = fixed_sdk_session("us-east-1", {
        "aws_access_key_id": access, "aws_secret_access_key": secret,
        "aws_session_token": session_token,
    })
    return pin_s3_region(session.client(
        "s3", endpoint_url=endpoint, verify=verify,
        config=explicit_endpoint_config(Config(
            signature_version="s3v4",
            retries={"mode": "standard", "total_max_attempts": 1},
            s3={"addressing_style": "path"},
            request_checksum_calculation="when_required",
            connect_timeout=5,
            read_timeout=30,
        )),
    ))


class LocalPostgres:
    """A fresh local metadata database, also used with an explicitly remote S3."""

    def __init__(self, root, pg_bin, *, postgres_tls=False):
        self.root, self.pg_bin = root, pg_bin
        self.postgres_tls = postgres_tls
        self.processes, self.logs = [], []
        self.pg_port = port()
        self.dsn = (
            f"host=127.0.0.1 port={self.pg_port} user=r6 dbname=postgres "
            "sslmode=disable gssencmode=disable"
        )

    def spawn(self, command, name, env=None):
        log = (self.root / name).open("ab")
        self.logs.append(log)
        p = subprocess.Popen([str(x) for x in command], stdout=log, stderr=log, env=env)
        self.processes.append(p)
        return p

    def start_pg(self):
        command = [
            self.pg_bin / "postgres", "-D", self.root / "pg", "-p", self.pg_port,
            "-h", "127.0.0.1", "-k", "",
        ]
        if self.postgres_tls:
            cert, key = self.root / "postgres-test.crt", self.root / "postgres-test.key"
            if not cert.exists():
                with (self.root / "postgres-tls.log").open("wb") as log:
                    subprocess.run(
                        [
                            "openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes",
                            "-days", "1", "-subj", "/CN=localhost",
                            "-out", str(cert), "-keyout", str(key),
                        ],
                        stdout=log,
                        stderr=subprocess.STDOUT,
                        check=True,
                        timeout=15,
                    )
                key.chmod(0o600)
            command.extend(
                ["-c", "ssl=on", "-c", f"ssl_cert_file={cert}", "-c", f"ssl_key_file={key}"]
            )
        self.pg = self.spawn(command, "postgres.log")

        def ready():
            with psycopg.connect(self.dsn) as c:
                return c.execute("SELECT 1").fetchone() == (1,)

        wait_ready(ready, self.pg)

    def __enter__(self):
        self.root.mkdir(mode=0o700)
        try:
            with (self.root / "initdb.log").open("wb") as log:
                subprocess.run(
                    [
                        str(self.pg_bin / "initdb"),
                        "-D",
                        str(self.root / "pg"),
                        "-U",
                        "r6",
                        "--auth=trust",
                        "--no-locale",
                        "--encoding=UTF8",
                    ],
                    stdout=log,
                    stderr=subprocess.STDOUT,
                    check=True,
                    timeout=60,
                )
            self.start_pg()
            return self
        except BaseException:
            self.stop_processes()
            raise

    def stop_processes(self):
        failure = None
        for p in reversed(self.processes):
            try:
                if p.poll() is None:
                    p.terminate()
                    try:
                        p.wait(timeout=15)
                    except subprocess.TimeoutExpired:
                        p.kill()
                        p.wait(timeout=15)
            except BaseException as error:
                if failure is None:
                    failure = error
        for log in self.logs:
            log.close()
        if failure is not None:
            raise failure

    def __exit__(self, *args):
        self.stop_processes()


class Services(LocalPostgres):
    def __init__(self, root, pg_bin, minio, object_root, *, postgres_tls=False, s3_tls=False):
        super().__init__(root, pg_bin, postgres_tls=postgres_tls)
        self.minio, self.object_root = minio, object_root
        self.s3_tls = s3_tls
        self.owns_object_root = False
        with minio.open("rb") as binary:
            if hashlib.file_digest(binary, "sha256").hexdigest() != MINIO_SHA:
                raise AssertionError("Test service executable differs from repository pin")
        self.s3_port, self.console_port = port(), port()
        scheme = "https" if s3_tls else "http"
        self.endpoint = f"{scheme}://127.0.0.1:{self.s3_port}"
        self.secret = secrets.token_hex(24)
        self.bucket = "vortex-r6-" + secrets.token_hex(8)
        self.env = {
            name: value for name, value in os.environ.items()
            if not name.startswith(("MINIO_", "AWS_"))
        }
        self.env.update(MINIO_ROOT_USER="r6-admin", MINIO_ROOT_PASSWORD=self.secret)
        self.s3_ca = None

    def tls_certificate(self):
        certs = self.root / "minio-certs"
        certs.mkdir(mode=0o700, exist_ok=True)
        cert, key = certs / "public.crt", certs / "private.key"
        if not cert.exists():
            with (self.root / "minio-tls.log").open("wb") as log:
                subprocess.run(
                    [
                        "openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes",
                        "-days", "1", "-subj", "/CN=127.0.0.1",
                        "-addext", "subjectAltName=IP:127.0.0.1",
                        "-out", str(cert), "-keyout", str(key),
                    ],
                    stdout=log,
                    stderr=subprocess.STDOUT,
                    check=True,
                    timeout=15,
                )
            key.chmod(0o600)
        self.s3_ca = cert
        return certs

    def start_s3(self):
        certs = self.root / "minio-certs"
        certs.mkdir(mode=0o700, exist_ok=True)
        if self.s3_tls:
            self.tls_certificate()
        # Even HTTP-only fixtures must not load a user's ~/.minio certs.
        command = [self.minio, "server", "--certs-dir", certs]
        command += [
            "--address", f"127.0.0.1:{self.s3_port}",
            "--console-address", f"127.0.0.1:{self.console_port}",
            self.object_root,
        ]
        self.s3 = self.spawn(command, "minio.log", self.env)
        context = ssl.create_default_context(cafile=str(self.s3_ca)) if self.s3_tls else None
        opener = urllib.request.build_opener(
            urllib.request.ProxyHandler({}), urllib.request.HTTPSHandler(context=context)
        )

        def ready():
            with opener.open(self.endpoint + "/minio/health/ready", timeout=1) as r:
                return r.status == 200

        wait_ready(ready, self.s3)

    def __enter__(self):
        super().__enter__()
        try:
            self.object_root.mkdir(mode=0o700)
            self.owns_object_root = True
            self.start_s3()
            self.root_client = client(
                self.endpoint, "r6-admin", self.secret,
                verify=str(self.s3_ca) if self.s3_tls else None,
            )
            self.root_client.create_bucket(Bucket=self.bucket)
            self.root_client.put_bucket_versioning(Bucket=self.bucket, VersioningConfiguration={"Status": "Enabled"})
            return self
        except BaseException:
            self.__exit__(None, None, None)
            raise

    def restart(self):
        self.crash_exit_codes = []
        for process in (self.pg, self.s3):
            process.kill()
            self.crash_exit_codes.append(process.wait(timeout=15))
        self.start_pg()
        self.start_s3()

    def __exit__(self, *args):
        super().__exit__(*args)
        # Never remove the owned directory while service shutdown is unknown.
        if self.owns_object_root:
            shutil.rmtree(self.object_root)
            self.owns_object_root = False
