# -*- coding: utf-8 -*-
"""将 lakehouse 与 manifests 上传到 SeaweedFS S3（9000）。

用法: python upload_lakehouse_s3.py
"""
import os
import sys
from concurrent.futures import ThreadPoolExecutor

import boto3
from botocore.client import Config

from config import S3_ACCESS_KEY, S3_ENDPOINT, S3_SECRET_KEY

ENDPOINT = S3_ENDPOINT
AK, SK = S3_ACCESS_KEY, S3_SECRET_KEY
BASE = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "data")

JOBS = [
    (os.path.join(BASE, "lakehouse"), "sr1-lakehouse"),
    (os.path.join(BASE, "manifests"), "sr1-manifests"),
]

s3 = boto3.client("s3", endpoint_url=ENDPOINT, aws_access_key_id=AK,
                  aws_secret_access_key=SK, config=Config(signature_version="s3v4"),
                  region_name="us-east-1")


def upload_one(args):
    path, bucket, key = args
    s3.upload_file(path, bucket, key)
    return key


def upload_dir(local, bucket, sub=""):
    from botocore.exceptions import ClientError
    try:
        s3.create_bucket(Bucket=bucket)
    except ClientError as e:
        if e.response["Error"]["Code"] not in ("BucketAlreadyOwnedByYou", "BucketAlreadyExists"):
            raise
    base = os.path.join(local, sub) if sub else local
    jobs = []
    for root, _, files in os.walk(base):
        for f in files:
            p = os.path.join(root, f)
            # key 始终相对 lakehouse 根, 保持 care/... 前缀
            jobs.append((p, bucket, os.path.relpath(p, local).replace("\\", "/")))
    ok = 0
    with ThreadPoolExecutor(max_workers=8) as ex:
        for _ in ex.map(upload_one, jobs):
            ok += 1
    return ok, len(jobs)


def verify(bucket):
    n, total = 0, 0
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket):
        for o in page.get("Contents", []):
            n += 1
            total += o["Size"]
    return n, total


if __name__ == "__main__":
    # target 形式: bucket 或 bucket/子目录 (如 sr1-lakehouse/care)
    targets = sys.argv[1:] or [b for _, b in JOBS]
    for spec in targets:
        bucket, _, sub = spec.partition("/")
        for local, b in JOBS:
            if b == bucket:
                ok, total = upload_dir(local, bucket, sub)
                n, sz = verify(bucket)
                print(f"{bucket}/{sub}: uploaded {ok}/{total}, verified {n} objects, "
                      f"{sz / 1048576:.1f} MB", flush=True)
