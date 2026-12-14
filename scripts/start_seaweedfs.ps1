# 启动 SR1 湖仓对象存储 (SeaweedFS)
# 端口: S3=9000, filer=8888, master=9333, volume=8080
# 凭据见 scripts/config.py（默认本地栈，SR1_* 环境变量可覆盖）
# 数据目录: data\seaweed
$SR1 = "d:\WORKSPACE\PERSONAL\research\SCIENCE\SR1"
& "$SR1\tools\seaweedfs\weed.exe" server `
    "-dir=$SR1\data\seaweed" `
    "-ip=127.0.0.1" `
    "-master.port=9333" `
    "-volume.port=8080" `
    "-volume.max=64" `
    "-filer" `
    "-s3" `
    "-s3.port=9000" `
    "-s3.config=$SR1\tools\seaweedfs\s3.json"
