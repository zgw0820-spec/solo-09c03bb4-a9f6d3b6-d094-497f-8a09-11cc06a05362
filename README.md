# 观测站冷库谱图调阅服务

单实例 FastAPI 调阅 API：按档号把原始谱图从本地**只读冷卷**回温到**按字节限额的工作卷**，
凭调阅单号在取件截止时间前下载。

## 运行

```bash
./scripts/seed_cold.sh        # 生成演示冷卷 ./data/cold（只读档案）和空工作卷 ./data/work
docker compose up --build     # 启动服务，监听 8000 端口
./scripts/demo.sh             # 端到端演示 + 断言自测（并发共享、到期、限额回收、失败重试）
```

演示脚本依赖：`curl`、`jq`、`python3`、`sha256sum`。`BASE_URL` 可指向其它地址。

## API

| 方法 | 路径 | 说明 |
|---|---|---|
| POST | `/retrievals` | 提交调阅单。body: `{"archive_id": "SPEC-0001", "ttl_seconds": 600}` → 201 返回单号与副本状态；档号不存在 404；空间不足 507 且 `detail.missing_bytes` 给出所缺字节 |
| GET | `/retrievals/{ticket_id}` | 查询调阅单：副本状态、回温进度、截止时间、是否已过期 |
| GET | `/retrievals/{ticket_id}/download` | 凭单号下载。回温中/失败 409；已过期 403；未知单号 404 |
| GET | `/archives` | 冷卷档案清单（档号、字节数） |
| GET | `/stats` | 工作卷占用（`used_bytes`/`quota_bytes`/逐副本明细）与冷卷实读字节数（`cold.bytes_read_total`） |
| POST | `/maintenance/recycle` | 主动回收全部符合条件的副本，返回释放字节数 |
| GET | `/healthz` | 健康检查 |

配置（环境变量，见 `docker-compose.yml`）：`COLD_DIR`、`WORK_DIR`、`WORK_QUOTA_BYTES`、
`CHUNK_SIZE_BYTES`、`RESTORE_CHUNK_DELAY_MS` / `DOWNLOAD_CHUNK_DELAY_MS`（人为放慢便于演示）、
`DEFAULT_TICKET_TTL_SECONDS`、`MAX_TICKET_TTL_SECONDS`。

## 行为规则与实现

- **同档并发共用一次回温**：同一档号的并发调阅单挂到同一个回温任务；未回收的完整副本
  直接复用，冷卷零重读（`/stats` 的 `cold.bytes_read_total` 可验证）。
- **写全才开放下载**：先写 `<档号>.part`，`fsync` 后原子 `rename` 就位；回温中下载返回 409。
- **凭单下载、到期禁新**：下载仅在请求时校验截止时间；已开始的下载流即使中途过期也读完。
- **回收条件**：副本 `ready` 且 `active_downloads == 0` 且关联调阅单**全部**到期。回收是
  按需的——准入时空间不足先回收合格副本，仍放不下则 507 报所缺字节；也可经
  `/maintenance/recycle` 主动触发。
- **限额记账**：准入时按档案全量预留配额，未写完的临时件从第一个字节起就占配额；
  失败即删残件并释放预留，下一次调阅自动重试。
- **重启对账**：启动时清理孤儿 `.part`，把已就位的完整文件收养为无单副本
  （无未到期单，立即可被回收），保证账实一致。

## 演示请求（核心场景）

### 并发申请共用一次回温

```bash
# 三个并发调阅单（同一档号）：两个会挂到第一个发起的回温上
for i in 1 2 3; do
  curl -s -X POST localhost:8000/retrievals -H 'Content-Type: application/json' \
    -d '{"archive_id":"SPEC-0001","ttl_seconds":600}' &
done; wait
# 回温完成前下载被拒：HTTP 409 "copy not fully written yet"
# 轮询 GET /retrievals/<ticket_id> 至 copy_state=ready 后，各自凭单下载；
# GET /stats 显示 cold.bytes_read_total 只增加了一个档案的字节数。
```

### 下载时到期

```bash
# 短时效调阅单（2 秒），下载流约 3.2 秒（演示限速）
T=$(curl -s -X POST localhost:8000/retrievals -H 'Content-Type: application/json' \
      -d '{"archive_id":"SPEC-0001","ttl_seconds":2}' | jq -r .ticket_id)
curl -s -OJ "localhost:8000/retrievals/$T/download" &   # 2 秒时单已过期，下载照常读完
sleep 4
curl -s -o /dev/null -w '%{http_code}\n' "localhost:8000/retrievals/$T/download"   # 403
```

`./scripts/demo.sh` 将上述场景连同限额/回收/失败重试固化为 31 项断言。

## 已知限制

- 单实例、内存态：调阅单不持久化，重启后旧单号失效（工作卷副本按上文规则收养）。
- 调阅单只增不删，长期运行需加票据清理；下载流为同步迭代器（Starlette 线程池执行），
  客户端断连时 `active_downloads` 依赖生成器收尾回收。
- 档号即冷卷文件名（白名单字符校验防路径穿越）；无认证授权，仅限内网受信环境。
