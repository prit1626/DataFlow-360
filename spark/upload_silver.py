"""Explicit upload of one validated local Silver snapshot."""
import argparse
import json
from pathlib import Path

import boto3

ROOT = Path(__file__).resolve().parents[1] / "data/silver"


def upload(client, bucket, root=ROOT):
    policy = client.get_public_access_block(Bucket=bucket)["PublicAccessBlockConfiguration"]
    if not all(policy.get(k) for k in ("BlockPublicAcls", "IgnorePublicAcls",
                                       "BlockPublicPolicy", "RestrictPublicBuckets")):
        raise ValueError("All four bucket public access blocks must be enabled")
    summary = root / "silver_summary.json"
    report = json.loads(summary.read_text(encoding="utf-8-sig"))
    if report["status"] != "SUCCESS":
        raise ValueError("Silver validation failed")
    base = root / "instacart"
    actual = {p.relative_to(base).as_posix(): p.stat().st_size for p in base.rglob("*.parquet")}
    expected = {f"{name}/{file}": size for name, ds in report["datasets"].items()
                for file, size in ds["files"].items()}
    if not actual or actual != expected:
        raise ValueError("Silver manifest mismatch")
    prefix = "silver/instacart/" + report["run_id"]
    files = [(base / key, key) for key in actual]
    files.append((summary, "_metadata/silver_summary.json"))
    for path, relative in files:
        key = f"{prefix}/{relative}"
        client.upload_file(str(path), bucket, key)
        if client.head_object(Bucket=bucket, Key=key)["ContentLength"] != path.stat().st_size:
            raise IOError(f"Upload size mismatch for {key}")
    return len(files)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--bucket", required=True)
    parser.add_argument("--region", required=True)
    args = parser.parse_args()
    print("Verified objects", upload(boto3.client("s3", region_name=args.region), args.bucket))
