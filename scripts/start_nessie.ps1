# -*- coding: utf-8 -*-
# 重启 Nessie (Iceberg REST catalog) 容器, 与 SeaweedFS(start_seaweedfs.ps1) 配套
# 依赖: 镜像 projectnessie/nessie:0.104.2 (image df016f5323a7, 若 tag 丢失用 ID)
$ErrorActionPreference = 'Stop'
# S3 凭据: 默认本地栈, SR1_S3_ACCESS_KEY / SR1_S3_SECRET_KEY 环境变量可覆盖 (见 scripts/config.py)
$s3ak = $env:SR1_S3_ACCESS_KEY; if (-not $s3ak) { $s3ak = 'sr1admin' }
$s3sk = $env:SR1_S3_SECRET_KEY; if (-not $s3sk) { $s3sk = 'sr1lakehouse2026' }
$image = 'projectnessie/nessie:0.104.2'
try { docker image inspect $image | Out-Null } catch { $image = 'df016f5323a7' }
docker rm -f sr1-nessie 2>$null
$opts = '-Dnessie.catalog.default-warehouse=SR1' +
    ' -Dnessie.catalog.warehouses.SR1.location=s3://sr1-lakehouse/' +
    ' -Dnessie.catalog.service.s3.default-options.endpoint=http://host.docker.internal:9000' +
    ' -Dnessie.catalog.service.s3.default-options.external-endpoint=http://127.0.0.1:9000' +
    ' -Dnessie.catalog.service.s3.default-options.path-style-access=true' +
    ' -Dnessie.catalog.service.s3.default-options.region=us-east-1' +
    ' -Dnessie.catalog.service.s3.default-options.access-key=urn:nessie-secret:quarkus:sr1creds' +
    " -Dsr1creds.name=$s3ak -Dsr1creds.secret=$s3sk"
docker run -d --name sr1-nessie -p 19120:19120 --restart unless-stopped -e JAVA_OPTS="$opts" $image
Write-Host 'Nessie starting on http://127.0.0.1:19120/iceberg (warehouse SR1 -> s3://sr1-lakehouse/)'
