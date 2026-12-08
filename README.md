# barcode-allocator — 单机领号服务

打标工位凭**送检单号 + 试片数**领一段连续条码，用于抽检试片按切割顺序贴码（补打用原号）。

- 不同单的号段并发领用也不重叠（进程内锁串行化，先刷盘后改内存）；
- 同单重试取回原号段（幂等）；片数改了报 `409` 冲突；
- 领号先写本地 WAL 并 `fsync`，**刷盘成功才回执**；
- 崩溃恢复重放 WAL；末尾半条记录截断忽略、不算领用，恢复后照常接单。

## 运行

### Docker Compose（推荐）

```bash
docker compose up --build -d
curl localhost:8080/healthz
```

服务在 `localhost:8080`，WAL 落在 `./data/allocator.wal`（bind mount，方便演示脚本直接构造半条记录）。`restart: unless-stopped` 保证崩溃后自动拉起。

### 本地（无 Docker）

```bash
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt
examples/local_server.sh start     # 自带重启循环，模拟 restart: unless-stopped
examples/local_server.sh stop
```

## API

| 方法 | 路径 | 说明 |
|---|---|---|
| `POST` | `/v1/claims` | 领号。body: `{"order_id","count","station"?}`；返回 `{"start","end","count","replayed","wait_ms","fsync_ms",...}`；同单同数幂等返回原号段，同单不同数返回 `409` |
| `GET` | `/v1/claims/{order_id}` | 查某单已领号段，未领返回 `404` |
| `GET` | `/v1/state` | `next_start`、全部号段、启动恢复信息 |
| `GET` | `/metrics` | 实际 `fsync_count`、领号/重放/冲突计数、最近领号耗时明细 |
| `POST` | `/admin/fsync-delay` | `{"ms": N}` 运行时设置 fsync 前的人为延时（模拟慢盘，演示用） |
| `GET` | `/healthz` | 健康检查 |

示例：

```bash
curl -X POST localhost:8080/v1/claims \
  -H 'Content-Type: application/json' \
  -d '{"order_id":"SO-2026-0001","count":5,"station":"ST-01"}'
# {"order_id":"SO-2026-0001","start":1,"end":5,"count":5,"replayed":false,...}
```

## WAL 格式与一致性约定

每条记录：`MAGIC("WL") | LEN(4B, BE) | JSON payload | CRC32(4B)`。
**一个号段当且仅当其 WAL 记录完整且已 fsync 才算发出**；内存态只是 WAL 的缓存，重启后由 `app/wal.py:scan` 重放重建。恢复扫到第一条不完整/CRC 不符的记录即停，保留此前全部有效记录，打开文件时把撕裂尾部截断，后续追加不会写在垃圾数据之上。

## 演示（两种中断 + 慢盘并发）

```bash
python3 examples/demo1_crash_after_fsync.py   # 刷盘后、回执前退出 → 重启重试拿原号段
python3 examples/demo2_torn_wal.py            # WAL 末尾半条 → 截断忽略，原号保留，照常接单
python3 examples/demo3_concurrent_slow_disk.py # 慢盘并发领号：实际刷盘次数 + 各工位等号耗时
```

脚本只用 Python 标准库。默认生命周期命令走 `docker compose stop/start allocator`，可用环境变量覆盖（本地模式）：

```bash
STOP_CMD="examples/local_server.sh stop" START_CMD="examples/local_server.sh start" \
  python3 examples/demo2_torn_wal.py
```

- demo1 依赖演示钩子：请求头 `X-Inject-Crash: after-fsync` 让进程在 fsync 后、回执前 `os._exit(1)`（需 `ENABLE_CRASH_INJECTION=1`，compose 默认开启，生产应关闭）。
- demo2 需要能写宿主机上的 WAL 文件（`WAL_FILE` 环境变量可改路径）。
- demo3 用 `STATIONS` / `FSYNC_DELAY_MS` 调整并发数和慢盘延时。

### 实测输出（本机验证，2026-12-08）

demo1（崩溃后重试拿原号段）：

```
[3] order B claims 4 pieces; service fsyncs then dies before the receipt
  connection dropped as expected (RemoteDisconnected: Remote end closed connection without response)
[5] B's crashed claim is durable
  B (recovered): {"order_id": "D1-B-...", "start": 4, "end": 7, "count": 4}
[6] B retries -> original range back, idempotent replay
  B (retry): {"start": 4, "end": 7, "replayed": true, ...}
[7] B retries with a different count -> 409 conflict
[8] next fresh order C continues right after B — no gap, no overlap
PASS demo1
```

demo2（半条记录恢复）：

```
  appended 52 torn bytes (of a 98-byte record) to data/allocator.wal
[4] previously issued ranges survived            # A: 10-11, B: 12-14 原样保留
[5] GET /v1/claims/D2-HALF-... -> 404 (not issued)
[6] recovery: {"torn_tail": true, "truncated_bytes": 52, ...}
[7] C gets the very next numbers                 # C: 15-16，半条没烧掉任何号
PASS demo2
```

demo3（8 工位、fsync 延时 80ms 的慢盘）：

```
    station        range    wait_ms   fsync_ms  client_ms
    ST-01       17-19           0.0        2.9       86.5
    ST-02       20-23          79.9        2.3      167.6
    ST-03       29-33         245.6        2.2      335.2
    ST-04       44-49         492.1        1.8      581.9
    ST-05       50-52         574.6        1.6      664.0
    ST-06       40-43         410.2        1.5      500.0
    ST-07       24-28         162.2        2.3      252.4
    ST-08       34-39         328.9        2.0      418.6
[4] 8 ranges disjoint: 17-19, 20-23, 24-28, 29-33, 34-39, 40-43, 44-49, 50-52
[5] one fsync per fresh claim (8 fsyncs, no batching, none lost)
PASS demo3: wall 667 ms (~80 ms/claim serialized on the slow disk)
```

等号耗时（`wait_ms`，服务端测的等锁时间）按 80ms 倍数阶梯上升，与慢盘下串行刷盘的预期一致。

## 测试

```bash
.venv/bin/python -m pytest -q     # 17 passed
```

覆盖：WAL 往返/半条截断/CRC 不符/坏 magic；号段连续、幂等重放不重复刷盘、冲突不写 WAL、重启后重试拿原号段、半条不算领用且恢复后照常领号、fsync 失败不烧号段、16 线程并发号段互不重叠且恰好铺满；API 层的 200/409/422、崩溃注入开关、metrics 与慢盘开关。

## 未完成 / 限制

- **Docker 镜像与 compose 未在本环境实测**（沙箱无 docker）：Dockerfile、compose YAML 已做静态校验，三个演示用等价的本地生命周期（`examples/local_server.sh` + 重启循环）跑通；在有 docker 的机器上 `docker compose up --build -d` 后可直接跑同一批脚本。
- 单进程单实例设计：号段一致性依赖进程内锁 + 本地 WAL 文件，**不能扩副本**；多机/高可用需要外置存储或主备，未实现。
- WAL 只增不减：没有快照/压缩，长期运行文件会变大（恢复耗时线性增长）；号段也不回收。
- 每次领号一次 fsync，无 group commit：慢盘下吞吐 ≈ 1/延时（demo3 实测 8 笔 667ms）。如需更高吞吐可批量刷盘，但回执时延分布会变。
- 崩溃注入钩子（`X-Inject-Crash`）和 `/admin/fsync-delay` 是演示接口，生产部署应关闭（`ENABLE_CRASH_INJECTION=0`）或加鉴权；当前服务整体无认证，默认只绑定可信网络。
- 容器内以 root 运行（方便写 bind mount 的 `./data`）；如需降权，自行调整 `Dockerfile` 并处理目录属主。
- metrics 存内存，重启清零；`/v1/state` 全量返回号段表，单量特别大时不适合频繁拉取。
