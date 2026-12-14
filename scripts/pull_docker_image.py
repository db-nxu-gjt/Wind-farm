# -*- coding: utf-8 -*-
"""通过 registry v2 API + HTTP 代理拉取 OCI 镜像并生成为 docker load 可导入的 OCI 归档。

用法: python pull_docker_image.py <repo:tag> [repo:tag ...]
示例: python pull_docker_image.py minio/minio:latest
"""
import gzip
import io
import json
import os
import sys
import tarfile
import urllib.request

from config import PROXY

ACCEPT = ",".join([
    "application/vnd.oci.image.index.v1+json",
    "application/vnd.oci.image.manifest.v1+json",
    "application/vnd.docker.distribution.manifest.list.v2+json",
    "application/vnd.docker.distribution.manifest.v2+json",
])

opener = urllib.request.build_opener(
    urllib.request.ProxyHandler({"http": PROXY, "https": PROXY}),
    urllib.request.HTTPSHandler(context=__import__("ssl").create_default_context()),
)


def http(url, token=None, accept=None, stream_to=None):
    req = urllib.request.Request(url)
    if token:
        req.add_header("Authorization", f"Bearer {token}")
    if accept:
        req.add_header("Accept", accept)
    with opener.open(req, timeout=120) as r:
        if stream_to:
            with open(stream_to, "wb") as f:
                while True:
                    chunk = r.read(1 << 20)
                    if not chunk:
                        break
                    f.write(chunk)
            return None
        return r.read()


def pull(repo, tag, out_dir, registry="docker.io"):
    # docker.io 的 v2 API 实际在 registry-1.docker.io (docker.io 现重定向到官网)
    host = "registry-1.docker.io" if registry == "docker.io" else registry
    os.makedirs(out_dir, exist_ok=True)
    blobs = os.path.join(out_dir, "blobs", "sha256")
    os.makedirs(blobs, exist_ok=True)

    if registry == "ghcr.io":
        tok = json.loads(http(
            f"https://ghcr.io/token?scope=repository:{repo}:pull")).get("token", "")
    else:
        tok = json.loads(http(
            f"https://auth.docker.io/token?service=registry.docker.io&scope=repository:{repo}:pull"))["token"]

    def put_blob(data):
        import hashlib
        d = hashlib.sha256(data).hexdigest()
        p = os.path.join(blobs, d)
        if not os.path.exists(p):
            with open(p, "wb") as f:
                f.write(data)
        return f"sha256:{d}", len(data)

    idx_raw = http(f"https://{host}/v2/{repo}/manifests/{tag}", tok, ACCEPT)
    idx = json.loads(idx_raw)
    mtype = idx.get("mediaType", "")
    ref_name = f"{repo}:{tag}"
    if "index" in mtype or "list" in mtype:  # 多架构 → 选 linux/amd64
        man = next(m for m in idx["manifests"]
                   if m.get("platform", {}).get("os") == "linux"
                   and m.get("platform", {}).get("architecture") == "amd64")
        man_raw = http(f"https://{host}/v2/{repo}/manifests/{man['digest']}", tok, ACCEPT)
        idx_ref, idx_size = put_blob(idx_raw)      # 保留 index 供 docker load
        man_ref, man_size = put_blob(man_raw)
        manifests_entry = {"mediaType": man.get("mediaType"), "digest": man_ref,
                           "size": man_size, "annotations": {"org.opencontainers.image.ref.name": ref_name}}
    else:
        man_raw = idx_raw
        man_ref, man_size = put_blob(man_raw)
        manifests_entry = {"mediaType": idx.get("mediaType"), "digest": man_ref,
                           "size": man_size, "annotations": {"org.opencontainers.image.ref.name": ref_name}}

    man = json.loads(man_raw)
    cfg_ref, cfg_size = put_blob(http(f"https://{host}/v2/{repo}/blobs/{man['config']['digest']}", tok))
    layer_refs = []
    total = 0
    for i, l in enumerate(man["layers"]):
        p = os.path.join(blobs, l["digest"].split(":", 1)[1] + ".part")
        http(f"https://{host}/v2/{repo}/blobs/{l['digest']}", tok, stream_to=p)
        with open(p, "rb") as f:
            data = f.read()
        os.remove(p)
        r, s = put_blob(data)
        layer_refs.append(r)
        total += s
        print(f"  layer {i + 1}/{len(man['layers'])} {l['digest'][:19]}.. {s >> 20} MB", flush=True)

    with open(os.path.join(out_dir, "index.json"), "w") as f:
        json.dump({"schemaVersion": 2, "manifests": [manifests_entry]}, f)
    with open(os.path.join(out_dir, "oci-layout"), "w") as f:
        json.dump({"imageLayoutVersion": "1.0.0"}, f)

    tar_path = os.path.join(os.path.dirname(out_dir.rstrip("\\")) or ".", f"{repo.replace('/', '_')}_{tag}-oci.tar")
    with tarfile.open(tar_path, "w") as t:
        for name in ("oci-layout", "index.json"):
            t.add(os.path.join(out_dir, name), arcname=name)
        t.add(os.path.join(out_dir, "blobs"), arcname="blobs")
    print(f"OK {repo}:{tag} -> {tar_path} ({total >> 20} MB layers)", flush=True)
    return tar_path


if __name__ == "__main__":
    for spec in sys.argv[1:]:
        registry = "docker.io"
        if spec.startswith("ghcr.io/"):
            registry, spec = "ghcr.io", spec.split("ghcr.io/", 1)[1]
        repo, tag = spec.rsplit(":", 1)
        pull(repo, tag, os.path.join("data", "docker-oci", repo.replace("/", "_")), registry)
