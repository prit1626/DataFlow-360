"""Explicit, resumable S3 upload of validated local Gold outputs."""
import argparse
import base64
import hashlib
import json
from pathlib import Path

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

ROOT = Path(__file__).resolve().parents[1] / "data/gold"


def checksum(path):
    with path.open("rb") as file:
        return base64.b64encode(hashlib.file_digest(file, "sha256").digest()).decode()


def inventory(root):
    manifest = root / "gold_summary.json"
    report = json.loads(manifest.read_text(encoding="utf-8-sig"))
    if report["status"] != "SUCCESS" or len(report["datasets"]) != 7:
        raise ValueError("Expected a successful seven-table run")
    base = root / "instacart"
    expected = {f"{name}/{file}": size for name, ds in report["datasets"].items()
                for file, size in ds["files"].items()}
    files = {p.relative_to(base).as_posix(): p for p in base.rglob("*.parquet")}
    if not files or {k: p.stat().st_size for k, p in files.items()} != expected:
        raise ValueError("Gold inventory mismatch")
    files["_metadata/gold_summary.json"] = manifest
    return "gold/instacart/" + report["run_id"], files


def upload(s3, bucket, root=ROOT):
    prefix, files = inventory(root)
    config = s3.get_public_access_block(Bucket=bucket)["PublicAccessBlockConfiguration"]
    if not all(config.get(k) for k in ("BlockPublicAcls", "IgnorePublicAcls",
                                       "BlockPublicPolicy", "RestrictPublicBuckets")):
        raise ValueError("All four S3 public access blocks are required")
    total = sum(p.stat().st_size for p in files.values())
    done = 0
    for i, (name, path) in enumerate(files.items(), 1):
        size = path.stat().st_size
        sha = checksum(path)
        obj = dict(Bucket=bucket, Key=f"{prefix}/{name}")

        def matches():
            try:
                head = s3.head_object(**obj, ChecksumMode="ENABLED")
            except ClientError as err:
                if err.response["Error"]["Code"] in ("404", "NoSuchKey", "NotFound"):
                    return False
                raise
            return head["ContentLength"] == size and head.get("ChecksumSHA256") == sha

        if not matches():
            print("Uploading", name, flush=True)
            with path.open("rb") as file:
                s3.put_object(**obj, Body=file, ChecksumSHA256=sha)
            if not matches():
                raise IOError("Failed S3 verification for " + name)
        done += size
        print(f"Verified {i}/{len(files)} {done}/{total} bytes ({done/total:.1%}) {name}", flush=True)
    return len(files)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--bucket", required=True)
    parser.add_argument("--region", required=True)
    args = parser.parse_args()
    client = boto3.client("s3", region_name=args.region,
                          config=Config(retries={"mode": "standard", "total_max_attempts": 5}))
    print("Verified objects", upload(client, args.bucket))
