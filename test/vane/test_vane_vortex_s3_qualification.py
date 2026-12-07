#!/usr/bin/env python3
"""Qualify the same R6 S3 contract against explicit MinIO TLS or real AWS S3.

The AWS entry never creates a bucket or IAM role and never falls back to MinIO.
All mutations and cleanup are confined to fresh, fixture-owned run prefixes.
"""

import argparse
import base64
import configparser
from contextlib import closing, contextmanager
from dataclasses import dataclass
import hashlib
import json
import os
from pathlib import Path
import re
import ssl
import stat
import sys
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit
from uuid import uuid4
from xml.etree import ElementTree

from botocore.config import Config
from botocore.exceptions import ClientError

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE), str(HERE.parents[1] / "scripts")]

from test_vane_vortex_postgres_rollover_sql import exercise as rollover
from test_vane_vortex_remote_static_b_sql import AuditedObjects
from vortex_remote_backend import (
    ContractError,
    RANGE_BLOCK_BYTES,
    S3Objects,
    Ticket,
    _send_once,
    dispatch,
    pin_s3_region,
    require,
    s3_client_config,
    sha,
)
from vortex_remote_services import LocalPostgres, Services, explicit_endpoint_config, fixed_sdk_session


ROOT = "vortex-r6-qualification/"
MAX_CLEANUP_VERSIONS = 256
MAX_ERROR_BYTES = 16 * 1024
AWS_BUCKET = re.compile(r"vortex-r6-qualification-[a-z0-9][a-z0-9-]{1,37}[a-z0-9]")
AWS_ROLE_NAME = re.compile(r"[A-Za-z0-9_+=,.@-]{1,64}")
SESSION_FIELDS = {"aws_access_key_id", "aws_secret_access_key", "aws_session_token"}


@dataclass(frozen=True)
class RunPrefixes:
    run_id: str

    def __post_init__(self):
        require(re.fullmatch(r"[0-9a-f]{32}", self.run_id), "BAD_QUALIFICATION_RUN")

    @classmethod
    def fresh(cls):
        return cls(uuid4().hex)

    @property
    def broker(self):
        return ROOT + "broker/" + self.run_id + "/"

    @property
    def control(self):
        return ROOT + "control/" + self.run_id + "/"


def require_aws_bucket(bucket):
    require(len(bucket) <= 63 and AWS_BUCKET.fullmatch(bucket), "DEDICATED_AWS_BUCKET_REQUIRED")


def policy(statements):
    return {"Version": "2012-10-17", "Statement": statements}


def allow(actions, resources, **extra):
    return {"Effect": "Allow", "Action": actions, "Resource": resources, **extra}


def explicit_version_condition():
    return {
        "StringLike": {"s3:versionid": "?*"},
        "StringNotEquals": {"s3:versionid": "null"},
    }


def broker_policy(bucket, prefix, *, minio):
    bucket_arn = "arn:aws:s3:::" + bucket
    object_arn = bucket_arn + "/" + prefix + "*"
    # An absent unversioned key must be distinguishable from access denied.
    # AWS requires ListBucket for that distinction, hence the dedicated bucket.
    delete = ["s3:DeleteObjectVersion"]
    if minio:
        # This MinIO release authorizes exact deletes through DeleteObject,
        # too. Its version-id condition keeps unversioned deletes forbidden.
        delete.append("s3:DeleteObject")
    return policy([
        allow(["s3:GetBucketVersioning", "s3:GetLifecycleConfiguration", "s3:ListBucket"], [bucket_arn]),
        allow(["s3:GetObject", "s3:GetObjectVersion", "s3:PutObject"], [object_arn]),
        allow(delete, [object_arn], Condition=explicit_version_condition()),
    ])


def aws_policies(bucket):
    require_aws_bucket(bucket)
    arn = "arn:aws:s3:::" + bucket
    objects = [arn + "/" + ROOT + "broker/*", arn + "/" + ROOT + "control/*"]
    return {
        "broker": broker_policy(bucket, ROOT + "broker/", minio=False),
        "auditor": policy([
            allow([
                "s3:ListBucket", "s3:GetBucketPolicy", "s3:GetBucketObjectLockConfiguration",
                "s3:GetEncryptionConfiguration",
            ], [arn]),
            allow(["s3:ListBucketVersions"], [arn], Condition={
                "StringLike": {"s3:prefix": [ROOT + "broker/*", ROOT + "control/*"]},
            }),
            allow(["s3:DeleteObjectVersion"], objects, Condition=explicit_version_condition()),
            allow(["s3:PutObject"], [arn + "/" + ROOT + "control/*"]),
        ]),
        "bucket_tls": policy([{
            "Effect": "Deny", "Principal": "*", "Action": "s3:*",
            "Resource": [arn, arn + "/*"],
            "Condition": {"Bool": {"aws:SecureTransport": "false"}},
        }]),
    }


@dataclass(frozen=True)
class Version:
    key: str
    version: str
    latest: bool
    marker: bool


class AuditRun:
    """Independent version oracle and exact cleanup, only under fresh run roots."""

    def __init__(self, client, bucket, prefixes, expected_owner=None):
        self.client, self.bucket, self.prefixes = client, bucket, prefixes
        self.expected_owner = expected_owner
        self.cleaned = None

    def call(self, method, **kwargs):
        if self.expected_owner is not None:
            kwargs["ExpectedBucketOwner"] = self.expected_owner
        return getattr(self.client, method)(Bucket=self.bucket, **kwargs)

    def inventory(self):
        entries = []
        for prefix in (self.prefixes.broker, self.prefixes.control):
            page = self.call(
                "list_object_versions", Prefix=prefix, MaxKeys=MAX_CLEANUP_VERSIONS + 1,
            )
            require(page.get("IsTruncated") is False, "QUALIFICATION_CLEANUP_BUDGET")
            for field, marker in (("Versions", False), ("DeleteMarkers", True)):
                for item in page.get(field, []):
                    key, version = item["Key"], item["VersionId"]
                    require(key.startswith(prefix), "QUALIFICATION_SCOPE_MISMATCH")
                    require(type(version) is str and version not in ("", "null"), "QUALIFICATION_VERSION_REQUIRED")
                    require(type(item["IsLatest"]) is bool, "QUALIFICATION_VERSION_INCOMPLETE")
                    entries.append(Version(key, version, item["IsLatest"], marker))
        require(len(entries) <= MAX_CLEANUP_VERSIONS, "QUALIFICATION_CLEANUP_BUDGET")
        require(len({(v.key, v.version) for v in entries}) == len(entries), "QUALIFICATION_DUPLICATE_VERSION")
        return entries

    def versions(self, key):
        require(key.startswith((self.prefixes.broker, self.prefixes.control)), "QUALIFICATION_SCOPE_MISMATCH")
        return {v for v in self.inventory() if v.key == key}

    def __enter__(self):
        # A collision is not a resumed run. In particular, do not clean it.
        require(not self.inventory(), "QUALIFICATION_PREFIX_NOT_EMPTY")
        return self

    def put_control(self, key, body):
        require(key.startswith(self.prefixes.control), "QUALIFICATION_SCOPE_MISMATCH")
        result = self.call(
            "put_object", Key=key, Body=body, IfNoneMatch="*",
            ContentLength=len(body), ChecksumSHA256=base64.b64encode(hashlib.sha256(body).digest()).decode(),
        )
        version = result.get("VersionId")
        require(type(version) is str and version not in ("", "null"), "QUALIFICATION_VERSION_REQUIRED")
        return version

    def __exit__(self, *args):
        # Validate the whole bounded inventory before the first deletion.
        # Non-current versions first, then current versions; never delete by
        # key alone, a bucket, another run, or an unbounded listing.
        entries = self.inventory()
        for item in sorted(entries, key=lambda v: (v.latest, v.key, v.version)):
            self.call("delete_object", Key=item.key, VersionId=item.version)
        require(not self.inventory(), "QUALIFICATION_CLEANUP_INCOMPLETE")
        self.cleaned = len(entries)


def expect_contract(code, operation, *args, **kwargs):
    try:
        operation(*args, **kwargs)
    except ContractError as error:
        require(str(error) == code, "UNEXPECTED_CONTRACT_ERROR")
    else:
        raise AssertionError("Expected " + code)


def expect_denied(operation, **kwargs):
    try:
        result = operation(**kwargs)
    except ClientError as error:
        require(
            error.response["ResponseMetadata"]["HTTPStatusCode"] == 403
            and error.response["Error"]["Code"] == "AccessDenied",
            "EXPECTED_IAM_ACCESS_DENIED",
        )
    else:
        if isinstance(result, dict) and "Body" in result:
            result["Body"].close()
        raise AssertionError("Expected IAM AccessDenied")


def check_ticket(ticket):
    url = urlsplit(ticket.url)
    require(url.scheme == "https", "QUALIFICATION_HTTPS_REQUIRED")
    # The worker uses a presigned request, including its short-lived session
    # token; no SDK credential is required by dispatch. Never print this URL.
    query = parse_qs(url.query)
    require(len(query.get("X-Amz-Security-Token", [])) == 1, "QUALIFICATION_SESSION_TOKEN_REQUIRED")


def expect_s3_error(ticket, body, status, code):
    """Verify the specific service rejection on the worker's wire path."""
    check_ticket(ticket)
    with _send_once(ticket, body) as response:
        require(response.status == status, "QUALIFICATION_S3_ERROR_STATUS")
        data = response.read(MAX_ERROR_BYTES + 1)
        require(len(data) <= MAX_ERROR_BYTES, "QUALIFICATION_S3_ERROR_BUDGET")
        try:
            error = ElementTree.fromstring(data)
        except ElementTree.ParseError:
            raise ContractError("QUALIFICATION_S3_ERROR_XML") from None
        require(error.tag == "Error" and error.findtext("Code") == code, "QUALIFICATION_S3_ERROR_CODE")


def expect_signed_denied(store, operation, method, key, *, version=None, expected_owner=None):
    # Only the qualification's own disposable key is used. The low-level signer
    # deliberately does not apply the DELETE-ticket guard, so we can verify the
    # S3-side permission independently of the broker's local validation.
    store.key(key)
    params, headers = {"Bucket": store.bucket, "Key": key}, {}
    if version is not None:
        params["VersionId"] = version
    if expected_owner is not None:
        params["ExpectedBucketOwner"] = expected_owner
        headers["x-amz-expected-bucket-owner"] = expected_owner
    ticket = store._signed_ticket(operation, method, params, headers)
    expect_s3_error(ticket, None, 403, "AccessDenied")


def check_auditor_payload_denied(audit, key, version):
    # AWS roles may have additional policies beyond the generated template.
    # Verify actual absence of payload read authority on our own broker data.
    # The local MinIO root auditor deliberately has a different role.
    require(audit.expected_owner is not None and key.startswith(audit.prefixes.broker), "QUALIFICATION_SCOPE_MISMATCH")
    expect_denied(audit.call, method="get_object", Key=key)
    expect_denied(audit.call, method="get_object", Key=key, VersionId=version)
    store = S3Objects(audit.client, audit.bucket, audit.prefixes.broker)
    for exact in (None, version):
        expect_signed_denied(store, "get_object", "GET", key, version=exact, expected_owner=audit.expected_owner)


def version_listing_ticket(store):
    # A separate bounded list request is qualified only on the fixture's
    # fresh broker prefix. No arbitrary bucket-wide version list is signed.
    params = {"Bucket": store.bucket, "Prefix": store.prefix, "MaxKeys": 1}
    url = store.client.generate_presigned_url("list_object_versions", Params=params, ExpiresIn=300)
    query = parse_qs(urlsplit(url).query, keep_blank_values=True)
    require(
        query.get("X-Amz-SignedHeaders") == ["host"] and "versions" in query
        and query.get("prefix") == [store.prefix] and query.get("max-keys") == ["1"],
        "QUALIFICATION_VERSION_LIST_SCOPE",
    )
    ticket = Ticket("GET", store.prefix, url, ())
    check_ticket(ticket)
    return ticket


def check_broker_version_listing(store, provider, key, version):
    params = {"Bucket": store.bucket, "Prefix": store.prefix, "MaxKeys": 1}
    ticket = version_listing_ticket(store)
    if provider == "aws":
        expect_denied(store.client.list_object_versions, **params)
        expect_s3_error(ticket, None, 403, "AccessDenied")
        return "denied"
    result = store.client.list_object_versions(**params)
    versions = result.get("Versions", [])
    require(
        result.get("IsTruncated") is False and not result.get("DeleteMarkers")
        and len(versions) == 1 and versions[0]["Key"] == key
        and versions[0]["VersionId"] == version and versions[0]["IsLatest"] is True,
        "QUALIFICATION_VERSION_INVENTORY_MISMATCH",
    )
    with _send_once(ticket) as response:
        require(response.status == 200, "QUALIFICATION_VERSION_LISTING")
        data = response.read(MAX_ERROR_BYTES + 1)
        require(len(data) <= MAX_ERROR_BYTES, "QUALIFICATION_VERSION_LISTING_BUDGET")
        try:
            page = ElementTree.fromstring(data)
        except ElementTree.ParseError:
            raise ContractError("QUALIFICATION_VERSION_LISTING_XML") from None
        require(page.tag.rsplit("}", 1)[-1] == "ListVersionsResult", "QUALIFICATION_VERSION_LISTING_XML")
        items = [child for child in page if child.tag.rsplit("}", 1)[-1] == "Version"]
        metadata = {child.tag.rsplit("}", 1)[-1]: child.text for child in page}
        require(
            len(items) == 1 and "DeleteMarker" not in metadata
            and metadata.get("Prefix") == store.prefix and metadata.get("IsTruncated") == "false",
            "QUALIFICATION_VERSION_INVENTORY_MISMATCH",
        )
        item = {child.tag.rsplit("}", 1)[-1]: child.text for child in items[0]}
        require(
            item.get("Key") == key and item.get("VersionId") == version and item.get("IsLatest") == "true",
            "QUALIFICATION_VERSION_INVENTORY_MISMATCH",
        )
    return "minio-listbucket-coupled"


def check_versions(audit, key, expected):
    actual = audit.versions(key)
    require(
        {(v.version, v.latest, v.marker) for v in actual} == set(expected),
        "QUALIFICATION_VERSION_INVENTORY_MISMATCH",
    )


def check_s3_contract(store, audit, provider):
    bucket, broker = store.bucket, store.client
    control = audit.prefixes.control + "sentinel"
    control_version = audit.put_control(control, b"owned control sentinel")
    # All negative operations target our own disposable synthetic objects.
    expect_denied(broker.get_object, Bucket=bucket, Key=control)
    expect_denied(broker.get_object, Bucket=bucket, Key=control, VersionId=control_version)
    expect_denied(broker.put_object, Bucket=bucket, Key=control + "-write", Body=b"test", IfNoneMatch="*")
    for version in (None, "null", control_version):
        params = {"Bucket": bucket, "Key": control}
        if version is not None:
            params["VersionId"] = version
        expect_denied(broker.delete_object, **params)
    # Policies can distinguish SDK header auth from presigned query auth.
    # Verify both, on the same fixture-owned control scope, with the broker's
    # restricted credentials. No auditor credential is used to sign tickets.
    control_store = S3Objects(broker, bucket, audit.prefixes.control)
    expect_signed_denied(control_store, "get_object", "GET", control)
    expect_signed_denied(control_store, "get_object", "GET", control, version=control_version)
    expect_s3_error(
        control_store.ticket(control + "-query-write", data=b"test", condition="*"),
        b"test", 403, "AccessDenied",
    )
    for version in (None, "null", control_version):
        expect_signed_denied(control_store, "delete_object", "DELETE", control, version=version)
    check_versions(audit, control, [(control_version, True, False)])
    require(
        not audit.versions(control + "-write") and not audit.versions(control + "-query-write"),
        "QUALIFICATION_UNEXPECTED_CONTROL_WRITE",
    )

    key = store.prefix + "protocol/payload"
    bad_key = store.prefix + "protocol/bad-checksum"
    body = bytes(i % 251 for i in range(2 * RANGE_BLOCK_BYTES + 17))
    second_body = b"replacement-" + body
    require(store.read(key) is None, "QUALIFICATION_MISSING_OBJECT")

    first_ticket = store.ticket(key, data=body, condition="*")
    check_ticket(first_ticket)
    receipt = dispatch(first_ticket, body)
    first = store.read(key)
    require(
        first and first["data"] == body and first["sha"] == sha(body)
        and first["size"] == len(body) and first["version"] == receipt.get("x-amz-version-id"),
        "QUALIFICATION_FIRST_PUT",
    )
    check_versions(audit, key, [(first["version"], True, False)])
    # The pinned MinIO server couples ListBucketVersions to ListBucket.
    # The listing must actually return our known version on MinIO; AWS's
    # distinct listing permission must reject both authentication forms.
    list_versions = check_broker_version_listing(store, provider, key, first["version"])
    if provider == "aws":
        check_auditor_payload_denied(audit, key, first["version"])
    require(store.read_exact_once(key, first["version"]) == first, "QUALIFICATION_EXACT_GET")
    for offset, length in ((0, 1), (RANGE_BLOCK_BYTES - 3, 17), (len(body) - 7, 7)):
        require(
            store.read_range_once(key, first["version"], first["etag"], len(body), offset, length)
            == body[offset:offset + length],
            "QUALIFICATION_RANGE_GET",
        )

    expect_contract("HTTP_412", dispatch, first_ticket, body)
    bad_ticket = store.ticket(bad_key, data=body, condition="*")
    check_ticket(bad_ticket)
    checksum_error = {"minio": "XAmzContentChecksumMismatch", "aws": "BadDigest"}[provider]
    expect_s3_error(bad_ticket, bytes([body[0] ^ 1]) + body[1:], 400, checksum_error)
    require(store.read(bad_key) is None and not audit.versions(bad_key), "QUALIFICATION_CHECKSUM_WRITE")

    replacement = store.ticket(key, data=second_body, condition=first["etag"])
    check_ticket(replacement)
    receipt = dispatch(replacement, second_body)
    second = store.read(key)
    require(
        second and second["data"] == second_body and second["sha"] == sha(second_body)
        and second["version"] == receipt.get("x-amz-version-id")
        and second["version"] != first["version"] and second["etag"] != first["etag"],
        "QUALIFICATION_REPLACEMENT",
    )
    check_versions(audit, key, [(first["version"], False, False), (second["version"], True, False)])
    require(store.read_exact_once(key, first["version"]) == first, "QUALIFICATION_OLD_VERSION")
    require(
        store.read_range_once(key, first["version"], first["etag"], len(body), 1, 31) == body[1:32],
        "QUALIFICATION_OLD_RANGE",
    )
    expect_contract("HTTP_412", dispatch, store.ticket(key, data=body, condition=first["etag"]), body)

    # No simple DELETE or null-version DELETE may create a marker or bypass
    # the exact-version contract, even for the broker's own fixture object.
    expect_denied(broker.delete_object, Bucket=bucket, Key=key)
    expect_denied(broker.delete_object, Bucket=bucket, Key=key, VersionId="null")
    expect_signed_denied(store, "delete_object", "DELETE", key)
    expect_signed_denied(store, "delete_object", "DELETE", key, version="null")
    expect_contract("EXACT_VERSION_REQUIRED", store.ticket, key)
    expect_contract("EXACT_VERSION_REQUIRED", store.ticket, key, version="null")
    check_versions(audit, key, [(first["version"], False, False), (second["version"], True, False)])

    barrier = b"fixture-stop-barrier"
    stop = store.ticket(key, data=barrier, condition=second["etag"])
    check_ticket(stop)
    receipt = dispatch(stop, barrier)
    stop_version = receipt.get("x-amz-version-id")
    require(type(stop_version) is str and stop_version not in ("", "null"), "QUALIFICATION_STOP_VERSION")
    for old in (first, second):
        deletion = store.ticket(key, version=old["version"])
        check_ticket(deletion)
        dispatch(deletion)
        require(
            store.read(key, old["version"]) is None and store.read_exact_once(key, old["version"]) is None,
            "QUALIFICATION_EXACT_GC",
        )
    require(store.read(key)["data"] == barrier, "QUALIFICATION_STOP_RETAINED")
    expect_contract("HTTP_412", dispatch, first_ticket, body)
    check_versions(audit, key, [(stop_version, True, False)])
    check_versions(audit, control, [(control_version, True, False)])
    return {
        "tls": "verified",
        "temporary_session_tickets": "passed",
        "profile": "versioned-no-active-lifecycle-no-mfa-delete",
        "iam_outside_prefix_read_write_delete": "denied",
        "iam_unversioned_and_null_delete": "denied",
        "iam_wire_forms": ["sdk-header", "presigned-query"],
        "auditor_payload_read": "denied" if provider == "aws" else "not-qualified-local-root-audit",
        "broker_version_listing": list_versions,
        "broker_version_listing_wire_forms": ["sdk-header", "presigned-query"],
        "checksum_mismatch_and_conditional_replay": "rejected",
        "checksum_service_error": checksum_error,
        "version_pinned_range_and_full_get": "passed",
        "exact_payload_versions_deleted": 2,
        "stop_barrier_retained": True,
    }


def sts_config():
    return Config(
        signature_version="v4", retries={"mode": "standard", "total_max_attempts": 1},
        connect_timeout=5, read_timeout=5, ignore_configured_endpoint_urls=True,
    )


def minio_broker(services, prefixes, *, duration_seconds=900):
    require(type(duration_seconds) is int and 900 <= duration_seconds <= 3600, "BAD_MINIO_SESSION_DURATION")
    root = fixed_sdk_session("us-east-1", {
        "aws_access_key_id": "r6-admin", "aws_secret_access_key": services.secret,
    })
    with closing(root.client(
        "sts", endpoint_url=services.endpoint, verify=str(services.s3_ca),
        config=explicit_endpoint_config(sts_config()),
    )) as sts:
        # Scope the temporary session to this run, not to the root S3 account.
        credentials = sts.assume_role(
            RoleArn="arn:aws:iam::000000000000:role/vortex-r6-fixture",
            RoleSessionName="vortex-r6-fixture",
            Policy=json.dumps(broker_policy(services.bucket, prefixes.broker, minio=True), separators=(",", ":")),
            DurationSeconds=duration_seconds,
        )["Credentials"]
    session = fixed_sdk_session("us-east-1", {
        "aws_access_key_id": credentials["AccessKeyId"],
        "aws_secret_access_key": credentials["SecretAccessKey"],
        "aws_session_token": credentials["SessionToken"],
    })
    return pin_s3_region(session.client(
        "s3", endpoint_url=services.endpoint, verify=str(services.s3_ca),
        config=explicit_endpoint_config(s3_client_config()),
    ))


def tls_probe(url):
    with _send_once(Ticket("GET", "tls-probe", url, ()), connect_timeout=5, read_timeout=5) as response:
        require(response.status == 200, "QUALIFICATION_TLS_PROBE")


def expect_certificate_error(url):
    try:
        tls_probe(url)
    except ssl.SSLCertVerificationError:
        return
    raise AssertionError("TLS certificate verification did not reject the connection")


def check_minio_tls(services):
    url = services.endpoint + "/minio/health/ready"
    # Fresh test certificate, no credentials on either failure probe.
    with patch.dict(os.environ):
        os.environ.pop("SSL_CERT_FILE", None)
        os.environ.pop("SSL_CERT_DIR", None)
        expect_certificate_error(url)
    with patch.dict(os.environ, {"SSL_CERT_FILE": str(services.s3_ca)}):
        expect_certificate_error(url.replace("127.0.0.1", "localhost"))
        tls_probe(url)
    return {"untrusted_certificate": "rejected", "wrong_hostname": "rejected"}


def role_principal(identity, account):
    arn = identity.get("Arn", "")
    require(identity.get("Account") == account, "AWS_ACCOUNT_MISMATCH")
    prefix = f"arn:aws:sts::{account}:assumed-role/"
    require(arn.startswith(prefix) and "/" in arn[len(prefix):], "AWS_ASSUMED_ROLE_REQUIRED")
    role, session = arn[len(prefix):].rsplit("/", 1)
    require(role and session, "AWS_ASSUMED_ROLE_REQUIRED")
    return prefix + role


def require_tls_bucket_policy(document, bucket):
    # Require the unconditional TLS denial from the generated policy. Do
    # not try an insecure authenticated request to prove it.
    expected = aws_policies(bucket)["bucket_tls"]["Statement"][0]
    statements = document.get("Statement", [])
    require(type(statements) is list, "AWS_TLS_BUCKET_POLICY_REQUIRED")
    for stmt in statements:
        if (
            stmt.get("Effect") == expected["Effect"]
            and stmt.get("Principal") == expected["Principal"]
            and stmt.get("Action") == expected["Action"]
            and isinstance(stmt.get("Resource"), list)
            and set(stmt["Resource"]) == set(expected["Resource"])
            and stmt.get("Condition") == expected["Condition"]
            and not ({"NotAction", "NotResource", "NotPrincipal"} & stmt.keys())
        ):
            return
    raise ContractError("AWS_TLS_BUCKET_POLICY_REQUIRED")


def load_session_profiles(path, names):
    """Read only the explicitly selected, already issued role sessions.

    Do not resolve a credential provider, assume a role, run a credential
    process, or use ambient credentials. Do not report parser data on error.
    """
    parser = configparser.ConfigParser(interpolation=None)
    try:
        require(path.is_file(), "AWS_CREDENTIALS_FILE_REQUIRED")
        with path.open(encoding="utf-8") as source:
            info = os.fstat(source.fileno())
            require(
                stat.S_ISREG(info.st_mode) and info.st_uid == os.geteuid() and not (info.st_mode & 0o077),
                "AWS_CREDENTIALS_FILE_NOT_PRIVATE",
            )
            parser.read_file(source)
    except (OSError, UnicodeError, configparser.Error):
        raise ContractError("AWS_CREDENTIALS_FILE_INVALID") from None
    require(not parser.defaults(), "AWS_CREDENTIAL_DEFAULTS_UNSUPPORTED")
    result = []
    for name in names:
        require(bool(name) and name != "default" and parser.has_section(name), "AWS_PROFILE_REQUIRED")
        values = dict(parser[name])
        require(set(values) == SESSION_FIELDS, "AWS_EXPLICIT_SESSION_FIELDS_REQUIRED")
        require(
            all(value and not any(ch.isspace() for ch in value) for value in values.values()),
            "AWS_TEMPORARY_CREDENTIALS_REQUIRED",
        )
        result.append(values)
    return result


def require_unlocked_bucket(auditor, bucket, account):
    # A qualification bucket must be freely collectible. Even an enabled
    # Object Lock configuration without default retention is out of scope.
    try:
        auditor.get_object_lock_configuration(Bucket=bucket, ExpectedBucketOwner=account)
    except ClientError as error:
        if error.response["Error"]["Code"] != "ObjectLockConfigurationNotFoundError":
            raise
    else:
        raise ContractError("AWS_OBJECT_LOCK_UNSUPPORTED")


def require_sse_s3_bucket(auditor, bucket, account):
    encryption = auditor.get_bucket_encryption(Bucket=bucket, ExpectedBucketOwner=account)
    rules = encryption.get("ServerSideEncryptionConfiguration", {}).get("Rules", [])
    require(
        len(rules) == 1 and rules[0].get("ApplyServerSideEncryptionByDefault", {}).get("SSEAlgorithm") == "AES256",
        "AWS_SSE_S3_REQUIRED",
    )


def aws_clients(args):
    require_aws_bucket(args.bucket)
    require(re.fullmatch(r"[0-9]{12}", args.expected_account), "BAD_AWS_ACCOUNT")
    require(args.confirm_dedicated_bucket, "DEDICATED_AWS_BUCKET_CONFIRMATION_REQUIRED")
    names = (args.broker_profile, args.audit_profile)
    roles = (args.broker_role_name, args.audit_role_name)
    require(names[0] != names[1] and roles[0] != roles[1], "DISTINCT_AWS_ROLES_REQUIRED")
    require(all(AWS_ROLE_NAME.fullmatch(role) for role in roles), "BAD_AWS_ROLE_NAME")
    credentials = load_session_profiles(args.credentials_file, names)
    sessions = [fixed_sdk_session(args.region, values) for values in credentials]
    require(
        args.region in sessions[0].get_available_regions("s3", partition_name="aws"),
        "AWS_COMMERCIAL_REGION_REQUIRED",
    )
    # No configured/custom endpoints and no AWS calls from the MinIO entry.
    s3_endpoint = f"https://s3.{args.region}.amazonaws.com"
    sts_endpoint = f"https://sts.{args.region}.amazonaws.com"
    for session, role in zip(sessions, roles):
        with closing(session.client(
            "sts", endpoint_url=sts_endpoint, verify=True, config=explicit_endpoint_config(sts_config()),
        )) as sts:
            principal = role_principal(sts.get_caller_identity(), args.expected_account)
        require(principal == f"arn:aws:sts::{args.expected_account}:assumed-role/{role}", "AWS_ROLE_MISMATCH")
    broker, auditor = [
        pin_s3_region(session.client(
            "s3", endpoint_url=s3_endpoint, verify=True, config=explicit_endpoint_config(s3_client_config()),
        ))
        for session in sessions
    ]
    head = auditor.head_bucket(Bucket=args.bucket, ExpectedBucketOwner=args.expected_account)
    region = head["ResponseMetadata"]["HTTPHeaders"].get("x-amz-bucket-region")
    require(region == args.region, "AWS_BUCKET_REGION_MISMATCH")
    document = json.loads(auditor.get_bucket_policy(
        Bucket=args.bucket, ExpectedBucketOwner=args.expected_account,
    )["Policy"])
    require_tls_bucket_policy(document, args.bucket)
    require_unlocked_bucket(auditor, args.bucket, args.expected_account)
    require_sse_s3_bucket(auditor, args.bucket, args.expected_account)
    return broker, auditor


def qualify(args, services, bucket, broker, auditor, prefixes, *, expected_owner=None):
    require(urlsplit(broker.meta.endpoint_url).scheme == "https", "QUALIFICATION_HTTPS_REQUIRED")
    metadata_transport = services.assert_private_transport()
    store = S3Objects(broker, bucket, prefixes.broker)
    store.profile()
    # Print only non-secret scope data, which lets an operator identify the
    # exact run if a service failure prevents the bounded cleanup.
    print(json.dumps({
        "provider": args.provider, "bucket": bucket, "run_id": prefixes.run_id,
        "broker_prefix": prefixes.broker, "control_prefix": prefixes.control,
    }), flush=True)
    audit = AuditRun(pin_s3_region(auditor), bucket, prefixes, expected_owner)
    with audit:
        protocol = check_s3_contract(store, audit, args.provider)
        native_dir = args.output_dir / "native-rollover"
        native_dir.mkdir(mode=0o700)
        native_args = argparse.Namespace(
            driver=args.driver, pack=args.pack, postgres_extension=args.postgres_extension,
            output_dir=native_dir,
        )
        # Carry the same scoped session through actual DuckLake SQL, SPFresh
        # range reads, publication, old reader protection and versioned GC.
        native_store = AuditedObjects(broker, bucket, prefixes.broker + "native/")
        native = rollover(native_args, services, native_store)
        require(native["status"] == "passed", "QUALIFICATION_NATIVE_ROLLOVER")
        require(not any(v.marker for v in audit.inventory()), "QUALIFICATION_UNEXPECTED_DELETE_MARKER")
    return {
        "schema": 1, "provider": args.provider, "status": "passed",
        "run_id": prefixes.run_id, "protocol": protocol, "native_rollover": native,
        "metadata_transport": metadata_transport,
        "native_worker_secrets": "private-empty-home-verified",
        "cleanup": {"exact_versions_deleted": audit.cleaned, "remaining_versions": 0},
    }


def parser():
    result = argparse.ArgumentParser(description=__doc__)
    modes = result.add_subparsers(dest="provider", required=True)
    for name in ("minio", "aws"):
        mode = modes.add_parser(name)
        for arg in ("pg-bin", "driver", "pack", "postgres-extension", "output-dir"):
            mode.add_argument("--" + arg, type=Path, required=True)
        if name == "minio":
            mode.add_argument("--minio", type=Path, required=True)
            mode.add_argument("--object-data-dir", type=Path, required=True)
        else:
            for arg in ("bucket", "region", "expected-account", "broker-profile", "audit-profile",
                        "broker-role-name", "audit-role-name"):
                mode.add_argument("--" + arg, required=True)
            mode.add_argument("--credentials-file", type=Path, required=True)
            mode.add_argument("--confirm-dedicated-bucket", action="store_true")
    modes.add_parser("aws-policies").add_argument("--bucket", required=True)
    return result


@contextmanager
def qualification_environment():
    # Main runs before any fixture threads/services start. The explicit
    # private PostgreSQL DSN must not be supplemented by libpq environment
    # defaults (e.g. another host or service), and children do not need any
    # ambient cloud credentials, SDK configuration or TLS key logging.
    with patch.dict(os.environ):
        for name in tuple(os.environ):
            if name.startswith(("PG", "AWS_", "MINIO_")) or name in (
                "BOTO_CONFIG", "BOTO_PATH", "BOTOCORE_EXPERIMENTAL__PLUGINS",
                "SSL_CERT_FILE", "SSL_CERT_DIR", "SSLKEYLOGFILE", "DUCKLAKE_VORTEX_PG_DSN",
            ):
                os.environ.pop(name)
        yield


def run_qualification(args):
    cpus = sorted(os.sched_getaffinity(0))
    require(len(cpus) == 2, "QUALIFICATION_REQUIRES_TWO_CPUS")
    args.output_dir = args.output_dir.resolve()
    args.output_dir.mkdir(mode=0o700)
    prefixes = RunPrefixes.fresh()
    if args.provider == "minio":
        with Services(
            args.output_dir / "services", args.pg_bin, args.minio, args.object_data_dir,
            s3_tls=True, private_socket=True,
        ) as services:
            tls = check_minio_tls(services)
            broker = minio_broker(services, prefixes)
            with patch.dict(os.environ, {"SSL_CERT_FILE": str(services.s3_ca)}):
                report = qualify(args, services, services.bucket, broker, services.root_client, prefixes)
            report["tls_negative_controls"] = tls
            report["minio_sha256"] = services.minio_sha256
            report["cpu_affinity"] = {
                "fixture": cpus,
                "postgres": sorted(os.sched_getaffinity(services.pg.pid)),
                "minio": sorted(os.sched_getaffinity(services.s3.pid)),
            }
    else:
        broker, auditor = aws_clients(args)
        with LocalPostgres(args.output_dir / "services", args.pg_bin, private_socket=True) as services:
            report = qualify(args, services, args.bucket, broker, auditor, prefixes, expected_owner=args.expected_account)
            report["region"] = args.region
            report["tls_bucket_policy"] = "verified"
            report["object_lock"] = "not-configured"
            report["encryption"] = "SSE-S3"
            report["cpu_affinity"] = {
                "fixture": cpus, "postgres": sorted(os.sched_getaffinity(services.pg.pid)),
            }
    require(all(value == cpus for value in report["cpu_affinity"].values()), "QUALIFICATION_CPU_AFFINITY")
    (args.output_dir / "report.json").write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report))


def main():
    args = parser().parse_args()
    if args.provider == "aws-policies":
        print(json.dumps(aws_policies(args.bucket), indent=2))
        return
    with qualification_environment():
        run_qualification(args)


if __name__ == "__main__":
    main()
