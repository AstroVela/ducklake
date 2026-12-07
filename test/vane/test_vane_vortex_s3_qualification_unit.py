#!/usr/bin/env python3
"""Offline guards for the S3 qualification fixture, not an AWS emulator."""

import argparse
import copy
import os
from pathlib import Path
import sys
import unittest
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit

import boto3
from botocore.stub import Stubber

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

import test_vane_vortex_s3_qualification as q
from test_vane_vortex_remote_static_b_sql import sql_environment
from vortex_remote_backend import ContractError, S3Objects, s3_client_config


BUCKET = "vortex-r6-qualification-fixture"
ACCOUNT = "123456789012"
PREFIXES = q.RunPrefixes("0123456789abcdef" * 2)


class AuditClient:
    def __init__(self):
        self.pages = {
            prefix: {"IsTruncated": False, "Versions": [], "DeleteMarkers": []}
            for prefix in (PREFIXES.broker, PREFIXES.control)
        }
        self.calls = []
        self.deletes = []

    def list_object_versions(self, **kwargs):
        self.calls.append(("list", kwargs))
        return copy.deepcopy(self.pages[kwargs["Prefix"]])

    def delete_object(self, **kwargs):
        self.calls.append(("delete", kwargs))
        self.deletes.append(kwargs)
        for page in self.pages.values():
            for field in ("Versions", "DeleteMarkers"):
                page[field] = [
                    item for item in page[field]
                    if (item["Key"], item["VersionId"]) != (kwargs["Key"], kwargs["VersionId"])
                ]
        return {}


def entry(key, version, latest=True):
    return {"Key": key, "VersionId": version, "IsLatest": latest}


class QualificationGuards(unittest.TestCase):
    def test_scope_collision_never_cleans_existing_versions(self):
        client = AuditClient()
        client.pages[PREFIXES.broker]["Versions"] = [entry(PREFIXES.broker + "old", "v1")]
        with self.assertRaisesRegex(ContractError, "^QUALIFICATION_PREFIX_NOT_EMPTY$"):
            with q.AuditRun(client, BUCKET, PREFIXES, ACCOUNT):
                self.fail("Existing run prefix was adopted")
        self.assertFalse(client.deletes)

    def test_cleanup_is_exact_and_noncurrent_first(self):
        client = AuditClient()
        audit = q.AuditRun(client, BUCKET, PREFIXES, ACCOUNT)
        with audit:
            key = PREFIXES.broker + "object"
            client.pages[PREFIXES.broker]["Versions"] = [
                entry(key, "current"), entry(key, "older", False),
            ]
            client.pages[PREFIXES.control]["DeleteMarkers"] = [
                entry(PREFIXES.control + "marker", "marker-version"),
            ]
        self.assertEqual(audit.cleaned, 3)
        self.assertEqual(client.deletes[0]["VersionId"], "older")
        self.assertEqual(
            {(args["Key"], args["VersionId"]) for args in client.deletes},
            {
                (PREFIXES.broker + "object", "current"),
                (PREFIXES.broker + "object", "older"),
                (PREFIXES.control + "marker", "marker-version"),
            },
        )
        for _, args in client.calls:
            self.assertEqual(args["Bucket"], BUCKET)
            self.assertEqual(args["ExpectedBucketOwner"], ACCOUNT)

    def test_bad_inventory_aborts_before_any_deletion(self):
        cases = (
            ("QUALIFICATION_CLEANUP_BUDGET", {"IsTruncated": True}),
            ("QUALIFICATION_CLEANUP_BUDGET", {"IsTruncated": None}),
            ("QUALIFICATION_SCOPE_MISMATCH", {"Versions": [entry("other-run/key", "v1")]}),
            ("QUALIFICATION_VERSION_REQUIRED", {"Versions": [entry(PREFIXES.control + "key", "null")]}),
            ("QUALIFICATION_DUPLICATE_VERSION", {
                "Versions": [entry(PREFIXES.control + "key", "v1")] * 2,
            }),
        )
        for code, page in cases:
            with self.subTest(code=code, page=page):
                client = AuditClient()
                with self.assertRaisesRegex(ContractError, "^" + code + "$"):
                    with q.AuditRun(client, BUCKET, PREFIXES, ACCOUNT):
                        client.pages[PREFIXES.broker]["Versions"] = [
                            entry(PREFIXES.broker + "valid", "v1"),
                        ]
                        client.pages[PREFIXES.control].update(page)
                self.assertFalse(client.deletes)

    def test_combined_budget_cannot_partially_clean(self):
        client = AuditClient()
        with self.assertRaisesRegex(ContractError, "^QUALIFICATION_CLEANUP_BUDGET$"):
            with q.AuditRun(client, BUCKET, PREFIXES, ACCOUNT):
                for prefix, count in ((PREFIXES.broker, 129), (PREFIXES.control, 128)):
                    client.pages[prefix]["Versions"] = [
                        entry(prefix + str(i), "v1") for i in range(count)
                    ]
        self.assertFalse(client.deletes)

    def test_aws_scope_and_profiles_are_explicit(self):
        with self.assertRaisesRegex(ContractError, "^DEDICATED_AWS_BUCKET_REQUIRED$"):
            q.aws_policies("production-bucket")
        with self.assertRaisesRegex(ContractError, "^BAD_QUALIFICATION_RUN$"):
            q.RunPrefixes("../another-run")
        args = argparse.Namespace(
            bucket=BUCKET, expected_account=ACCOUNT, confirm_dedicated_bucket=False,
            broker_profile="broker", audit_profile="auditor",
        )
        with patch.object(q.boto3, "Session") as session:
            with self.assertRaisesRegex(ContractError, "^DEDICATED_AWS_BUCKET_CONFIRMATION_REQUIRED$"):
                q.aws_clients(args)
            args.confirm_dedicated_bucket = True
            args.audit_profile = args.broker_profile
            with self.assertRaisesRegex(ContractError, "^DISTINCT_AWS_ROLES_REQUIRED$"):
                q.aws_clients(args)
            session.assert_not_called()

    def test_role_identity_and_tls_policy(self):
        arn = f"arn:aws:sts::{ACCOUNT}:assumed-role/broker/test-session"
        self.assertEqual(q.role_principal({"Account": ACCOUNT, "Arn": arn}, ACCOUNT), arn.rsplit("/", 1)[0])
        with self.assertRaisesRegex(ContractError, "^AWS_ACCOUNT_MISMATCH$"):
            q.role_principal({"Account": "000000000000", "Arn": arn}, ACCOUNT)
        with self.assertRaisesRegex(ContractError, "^AWS_ASSUMED_ROLE_REQUIRED$"):
            q.role_principal({"Account": ACCOUNT, "Arn": f"arn:aws:iam::{ACCOUNT}:user/broker"}, ACCOUNT)
        docs = q.aws_policies(BUCKET)
        q.require_tls_bucket_policy(docs["bucket_tls"], BUCKET)
        wrong = copy.deepcopy(docs["bucket_tls"])
        wrong["Statement"][0]["Condition"]["Bool"]["aws:SecureTransport"] = "true"
        with self.assertRaisesRegex(ContractError, "^AWS_TLS_BUCKET_POLICY_REQUIRED$"):
            q.require_tls_bucket_policy(wrong, BUCKET)

    def test_provider_specific_delete_policy(self):
        aws = q.broker_policy(BUCKET, PREFIXES.broker, minio=False)
        minio = q.broker_policy(BUCKET, PREFIXES.broker, minio=True)
        self.assertEqual(aws["Statement"][-1]["Action"], ["s3:DeleteObjectVersion"])
        self.assertEqual(minio["Statement"][-1]["Action"], ["s3:DeleteObjectVersion", "s3:DeleteObject"])
        for doc in (aws, minio):
            self.assertEqual(doc["Statement"][-1]["Condition"], q.explicit_version_condition())
            self.assertEqual(doc["Statement"][-1]["Resource"], ["arn:aws:s3:::" + BUCKET + "/" + PREFIXES.broker + "*"])

    def test_signed_aws_wire_profile_without_network(self):
        # Synthetic credentials only; this proves local URL/header construction,
        # not any Amazon service result.
        client = boto3.client(
            "s3", endpoint_url="https://s3.us-east-1.amazonaws.com", region_name="us-east-1",
            aws_access_key_id="ASIAFIXTUREEXAMPLE", aws_secret_access_key="fixture-secret",
            aws_session_token="fixture-session-token", config=s3_client_config(),
        )
        store = S3Objects(client, BUCKET, PREFIXES.broker)
        key = PREFIXES.broker + "object"
        put = store.ticket(key, data=b"test", condition="*")
        q.check_ticket(put)
        parsed = urlsplit(put.url)
        self.assertEqual(parsed.netloc, "s3.us-east-1.amazonaws.com")
        self.assertEqual(parsed.path, "/" + BUCKET + "/" + key)
        query = parse_qs(parsed.query)
        self.assertEqual(
            set(query["X-Amz-SignedHeaders"][0].split(";")),
            {"host", "content-length", "if-none-match", "x-amz-checksum-sha256"},
        )
        deleted = store.ticket(key, version="fixture-version")
        self.assertEqual(parse_qs(urlsplit(deleted.url).query)["versionId"], ["fixture-version"])
        signed = "host%3Bcontent-length%3Bif-none-match%3Bx-amz-checksum-sha256"
        for headers, error in (
            ("host", "REQUIRED_HEADERS_NOT_SIGNED"),
            (signed + "%3Bx-unexpected", "UNSUPPORTED_SIGNED_HEADER"),
        ):
            with patch.object(client, "generate_presigned_url", return_value="https://example.invalid/?X-Amz-SignedHeaders=" + headers):
                with self.assertRaisesRegex(ContractError, "^" + error + "$"):
                    store.ticket(key, data=b"test", condition="*")
        with Stubber(client) as stub:
            stub.add_response(
                "get_bucket_versioning", {"Status": "Enabled", "MFADelete": "Enabled"},
                {"Bucket": BUCKET},
            )
            with self.assertRaisesRegex(ContractError, "^MFA_DELETE_UNSUPPORTED$"):
                store.profile()

    def test_worker_environment_does_not_inherit_cloud_credentials(self):
        injected = {
            "AWS_ACCESS_KEY_ID": "fixture-key", "AWS_SECRET_ACCESS_KEY": "fixture-secret",
            "AWS_SESSION_TOKEN": "fixture-token", "AWS_PROFILE": "fixture-profile",
            "MINIO_ROOT_PASSWORD": "fixture-password", "BOTO_CONFIG": "fixture-config",
        }
        with patch.dict(os.environ, injected):
            env = sql_environment("/tmp/fixture.sock", "/tmp/fixture-cache")
        self.assertFalse(set(injected) & env.keys())
        self.assertEqual(env["AWS_SHARED_CREDENTIALS_FILE"], os.devnull)
        self.assertEqual(env["AWS_CONFIG_FILE"], os.devnull)
        self.assertEqual(env["AWS_EC2_METADATA_DISABLED"], "true")


if __name__ == "__main__":
    unittest.main()
