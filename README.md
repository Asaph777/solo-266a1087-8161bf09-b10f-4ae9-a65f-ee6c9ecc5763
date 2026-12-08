# barcode-allocator — 单机领号服务

打标工位凭**送检单号 + 试片数**领一段连续条码，用于抽检试片按切割顺序贴码（补打用原号）。

- 不同单的号段并发领用也不重叠（进程内锁串行化，先刷盘后改内存）；
- 同单重试取回原号段（幂等）；片数改了报 `409` 冲突；
- **旧卷叠号**：旧卷里两张送检单的完整记录条码重叠时，记录原样保留、绝不重写；
  叠号单一律拒绝整单补打（`409 range_overlap`），未叠号单照常补打；
  按单号查询列出直接叠号的送检单与交叠号段；重启后规则不变；
- 新单从所有已记录号段的**最大尾号 +1** 开始领（含旧记录，含恢复后的再次重启）；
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
| `POST` | `/v1/claims` | 领号。body: `{"order_id","count","station"?}`；返回 `{"start","end","count","replayed","wait_ms","fsync_ms",...}`；同单同数幂等返回原号段，同单不同数返回 `409 count_conflict`；**叠号旧单**返回 `409 range_overlap`（含 `overlapping_orders` 和逐段 `overlaps`） |
| `GET` | `/v1/claims/{order_id}` | 查某单已领号段；额外返回 `overlapped`、`reprint_allowed`、`overlapping_orders`、`overlaps`（每段 `overlap_start`/`overlap_end`）。未领返回 `404` |
| `GET` | `/v1/state` | `next_start`、叠号单清单、号段表（`?include_orders=false` 可省去大表）、启动恢复信息（含 `recovery_ms`、叠号统计） |
| `GET` | `/metrics` | 实际 `fsync_count`、领号/重放/冲突/叠号拒绝计数、最近领号耗时明细 |
| `POST` | `/admin/fsync-delay` | `{"ms": N}` 运行时设置 fsync 前的人为延时（模拟慢盘，演示用） |
| `GET` | `/healthz` | 健康检查 |

示例：

```bash
curl -X POST localhost:8080/v1/claims \
  -H 'Content-Type: application/json' \
  -d '{"order_id":"SO-2026-0001","count":5,"station":"ST-01"}'
# {"order_id":"SO-2026-0001","start":1,"end":5,"count":5,"replayed":false,...}

# 旧卷叠号单：查询列出直接叠号的送检单与交叠号段（工位核对已贴码试片）
curl localhost:8080/v1/claims/OLD-OV-0-A
# {"order_id":"OLD-OV-0-A","start":1,"end":2,"count":2,
#  "overlapped":true,"reprint_allowed":false,
#  "overlapping_orders":["OLD-OV-0-B"],
#  "overlaps":[{"order_id":"OLD-OV-0-B","start":2,"end":3,
#               "overlap_start":2,"overlap_end":2}]}

# 叠号单补打：整单拒绝
curl -X POST localhost:8080/v1/claims -H 'Content-Type: application/json' \
  -d '{"order_id":"OLD-OV-0-A","count":2}'
# 409 {"detail":{"error":"range_overlap","existing_range":[1,2],
#       "overlapping_orders":["OLD-OV-0-B"],"overlaps":[...]}}
```

旧卷夹具生成（只写完整旧格式记录，供本地验证）：

```bash
python3 examples/make_overlap_wal.py --out /tmp/old.wal --pairs 3 --tail-orders 2
WAL_PATH=/tmp/old.wal python3 -m uvicorn app.main:app --port 8091   # 独立实例，不动 ./data 原卷
python3 examples/demo4_old_overlap.py                              # 或用 compose 生命周期跑整卷演示
```

## WAL 格式与一致性约定

每条记录：`MAGIC("WL") | LEN(4B, BE) | JSON payload | CRC32(4B)`。
**一个号段当且仅当其 WAL 记录完整且已 fsync 才算发出**；内存态只是 WAL 的缓存，重启后由 `app/wal.py:scan` 重放重建。恢复扫到第一条不完整/CRC 不符的记录即停，保留此前全部有效记录，打开文件时把撕裂尾部截断，后续追加不会写在垃圾数据之上。

### 旧卷叠号规则（兼容旧版发出的完整记录）

旧版可能已经为不同送检单发出重叠号段，且两条记录都是完整、已 fsync 的。本服务**不修改、不删除、不截断这些记录**，只做三件事：

1. **拒绝整单补打**：只要该单的记录号段与任一其他单的号段有交集（`max(start) <= min(end)`），
   `POST /v1/claims` 返回 `409 range_overlap`，不会发新号、不写 WAL、不刷盘。整单拒绝，
   不提供“只补未叠号部分”的接口——同一张单的试片顺序不允许被撕开。
2. **查询给工位核对**：`GET /v1/claims/{order_id}` 返回直接叠号的其他单（`overlapping_orders`）
   以及每一段的交叠号段（`overlap_start`/`overlap_end`），附 `reprint_allowed: false`。
   只列*直接*叠号的单，不把“邻接但不交叠”的单算进去。
3. **续发**：恢复时把全部记录（含叠号旧记录）纳入，新单从 `max(start + count) + 1` 起领；
   叠号单不占“冲突”以外的任何新号。每次重启都用同一算法重建叠号索引，规则不变。

叠号检测用扫描线（O(n log n)），恢复信息里有 `overlapping_orders / overlapping_pairs /
overlap_segments` 便于核对；单号查询命中时才对单个单号枚举叠号明细。

## 演示（两种中断 + 慢盘并发 + 旧卷叠号）

```bash
python3 examples/demo1_crash_after_fsync.py   # 刷盘后、回执前退出 → 重启重试拿原号段
python3 examples/demo2_torn_wal.py            # WAL 末尾半条 → 截断忽略，原号保留，照常接单
python3 examples/demo3_concurrent_slow_disk.py # 慢盘并发领号：实际刷盘次数 + 各工位等号耗时
python3 examples/demo4_old_overlap.py         # 旧卷叠号：拒绝整单补打、查叠号明细、续发、再重启
```

脚本只用 Python 标准库。默认生命周期命令走 `docker compose stop/start allocator`，可用环境变量覆盖（本地模式）：

```bash
STOP_CMD="examples/local_server.sh stop" START_CMD="examples/local_server.sh start" \
  python3 examples/demo4_old_overlap.py
```

- demo1 依赖演示钩子：请求头 `X-Inject-Crash: after-fsync` 让进程在 fsync 后、回执前 `os._exit(1)`（需 `ENABLE_CRASH_INJECTION=1`，compose 默认开启，生产应关闭）。
- demo2 需要能写宿主机上的 WAL 文件（`WAL_FILE` 环境变量可改路径）。
- demo3 用 `STATIONS` / `FSYNC_DELAY_MS` 调整并发数和慢盘延时。
- demo4 先备份原 WAL 再写入撞号夹具，结尾自动还原（`KEEP_WAL=1` 保留现场）。
  规模可调：`PAIRS=5000 TAIL_ORDERS=1000 SIZE_SCALE=100 python3 examples/demo4_old_overlap.py`
  （`examples/make_overlap_wal.py --out /tmp/old.wal --pairs N --tail-orders M` 可单独生成夹具）。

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

### 旧卷叠号实测（本机验证，2026-12-08，本地生命周期等价 compose）

demo4 默认夹具（200 对叠号旧单 + 50 张未叠号旧单 + 末尾半条，共 450 条完整记录）：

```
fixture: 200 overlapping pairs + 50 clean orders ... first pair OLD-OV-0-A 1-2 vs OLD-OV-0-B 2-3
recovery: {"records_replayed":450,"orders":450,"next_start":701,"torn_tail":true,
           "truncated_bytes":50,"overlapping_orders":400,"overlapping_pairs":200,
           "overlap_segments":250,"recovery_ms":6.193}
start -> /healthz ready: 514 ms
start -> first range issued (含新单 fsync): 515 ms
first GET 叠号明细: 1.84 ms
OLD-OV-0-A / OLD-OV-0-B 补打 -> 409 range_overlap（互列对方为叠号单、交叠号段 2-2）
OLD-OK-49 补打 -> 200 replayed（原号段 699-700）
新单 -> 701 起（= 最大尾号 700 + 1）
再次重启: recovery_ms 3.731 ms，next_start 704 接续，叠号单仍 409
```

规模放大（5000 对叠号 + 1000 张未叠号，`SIZE_SCALE=100`，11000 条记录 / 1.0 MB WAL）：

```
recovery: {"records_replayed":11000,"overlapping_orders":10000,"overlapping_pairs":5000,
           "overlap_segments":6000,"recovery_ms":85.823}
start -> /healthz ready: 1017 ms；start -> first range issued: 1019 ms
first GET 叠号明细: 8.42 ms
再次重启: recovery_ms 73.969 ms，next_start 1700001 起
```

启动到可领号耗时 = 进程拉起 + 恢复扫描（`recovery_ms`）+ 首次领号 fsync；两者都在
`/v1/state` 的 `recovery.recovery_ms` 和 `recent_claims.total_ms` 里可独立观察。

## 测试

```bash
.venv/bin/python -m pytest -q     # 26 passed
```

覆盖：WAL 往返/半条截断/CRC 不符/坏 magic；号段连续、幂等重放不重复刷盘、冲突不写 WAL、重启后重试拿原号段、半条不算领用且恢复后照常领号、fsync 失败不烧号段、16 线程并发号段互不重叠且恰好铺满；API 层的 200/409/422、崩溃注入开关、metrics 与慢盘开关；
**旧卷叠号**：完整旧记录原样保留（字节级不变）、叠号单同数/不同数都返回 409 range_overlap 且不刷盘、干净旧单幂等重放、新单从最大尾号续发、叠号明细/交叠号段查询、半条尾截断不影响叠号索引、再次重启规则与字节不变、API 层 `range_overlap` 明细与 `/v1/state` 叠号统计。

## 未完成 / 限制

- **Docker 镜像与 compose 未在本环境实测**（沙箱无 docker）：Dockerfile、compose YAML 已做静态校验，四个演示用等价的本地生命周期（`examples/local_server.sh` + 重启循环）跑通；在有 docker 的机器上 `docker compose up --build -d` 后可直接跑同一批脚本（demo4 沿用 `./data` bind mount 原数据卷）。
- 单进程单实例设计：号段一致性依赖进程内锁 + 本地 WAL 文件，**不能扩副本**；多机/高可用需要外置存储或主备，未实现。
- WAL 只增不减：没有快照/压缩，长期运行文件会变大（恢复耗时线性增长）；号段也不回收。
- 每次领号一次 fsync，无 group commit：慢盘下吞吐 ≈ 1/延时（demo3 实测 8 笔 667ms）。如需更高吞吐可批量刷盘，但回执时延分布会变。
- 崩溃注入钩子（`X-Inject-Crash`）和 `/admin/fsync-delay` 是演示接口，生产部署应关闭（`ENABLE_CRASH_INJECTION=0`）或加鉴权；当前服务整体无认证，默认只绑定可信网络。
- 容器内以 root 运行（方便写 bind mount 的 `./data`）；如需降权，自行调整 `Dockerfile` 并处理目录属主。
- metrics 存内存，重启清零；`/v1/state` 默认全量返回号段表（叠号夹具 11000 单约 1 秒），
  单量特别大时用 `?include_orders=false`；按单号查询叠号明细最坏 O(n)（命中叠号单时）。
- 旧卷叠号没有任何“人工裁决/合并”接口：叠号单永久拒绝补打（记录原样保留），
  需要解绑只能线下换号或换单；叠号单的已贴试片由工位按查询结果人工核对。
- 叠号检测是“直接交叠”，不做传递闭包：与叠号单邻接但号段本身不相交的单不算叠号，照常补打。
