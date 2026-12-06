# Redis Cluster 迁槽并发读取演示

演示应用在槽迁移期间同时读取“已搬 / 未搬”的同槽会话键，并在页面上展示每个键
实际走过的节点、重定向路径和本批新开的连接数。

```
浏览器 ──► Flask (app/web.py) ──► ClusterReader ──► redis-1/2/3 (3 master, 16384 slots)
                                   │
                                   ├─ ASK   : 目标节点上同一连接顺序发送 ASKING + GET，槽归属不变
                                   └─ MOVED : 更新本地槽归属表，换目标重连后再读
```

* 三个 master 节点由 `scripts/cluster-init.sh` 用 `redis-cli --cluster create` 组建。
* 样例键 `{account}:1000` 与 `{account}:1001` 因 hash tag 落在同一个槽（1407，属于 node1）。
* 迁移只搬一个键后，槽仍处于 MIGRATING/IMPORTING：已搬的键读到 `ASK`，未搬、
  仍留在源节点的键直接本地返回；读到目标节点的请求在**同一连接**上先 `ASKING`
  再发原始 `GET`，且不修改槽归属。
* 提交槽归属后，所有节点都指向 node2；第一次读取收到 `MOVED`，客户端更新槽归属，
  同批仍在源节点上的键会被丢弃（日志与响应里的 `dropped` 列出），之后读取直达 node2。
* 一次读取从发起时开始计时，所有重定向（连接、排队、回包）都消耗同一个时限；
  超时报 `timeout`，键不存在报 `miss`，协议/拓扑问题报 `error`，三者分开统计。

## 槽主换址（节点 ID 不变、地址变化）的读取修复

槽主节点**换了地址但节点 ID 不变**（会话与槽归属都还在）时，旧地址会拒连。
修复后的读取路径（`app/cluster_reader.py`）：

1. 读到缓存的旧地址连接被拒/重置时，不再直接报错，而是按**节点 ID** 向仍可达的
   其他节点发 `CLUSTER NODES` 查询该 ID 的新地址；一个节点查不到（还没 gossip 到、
   或只记得旧地址）就继续问下一个节点。
2. 查到候选后先连过去用 `CLUSTER MYID` 核对节点 ID，确认无误才更新地址缓存
   （`addrs` / `id_by_addr`），随后用**读取剩余的时限**在新地址上重读；该节点其他
   槽的后续批读直接命中新地址，不再触发查询。
3. 并发读碰到同一旧地址时**共用一次正在进行的查址**（single-flight，按节点 ID 合并），
   各键仍按自己的时限到期先返回：短时限读在自己的 deadline 超时返回 `timeout`，查址
   本身在独立的解析线程上继续，长时限读仍能等到新地址并读到值。
4. 健康节点上的读不受影响（它们的槽不指向坏地址，根本不进入查址）。
5. 所有可达节点都查不到新地址时返回带说明的 `error`（或在时限内为 `timeout`），失败
   结果不缓存；后续批读会重新发起查址。
6. 页面逐键结果保留实际路径，新增一跳 `REDISCOVER 旧地址 -> 新地址`；`ASK`/`MOVED`
   逻辑保持不变。换址后短暂的集群总线重握期，节点可能回 `CLUSTERDOWN/TRYAGAIN/LOADING`，
   读取会在剩余时限内同连接有限重试，而不是立刻判错。

### 可重复的换址 / 慢查址场景

* Docker Compose：`docker compose up -d` 后执行 `scripts/relocate-node1.sh`，它把
  `redis-1` 停掉、用**同一数据卷**（节点 ID 存在 `nodes.conf`，故 ID 不变）起一个
  `redis-1b`，地址由 `redis-1:6379` 变为 `redis-1b:6379`；`scripts/restore-node1.sh`
  还原。`web` 服务的 `REDISCOVER_DELAY_MS=1000` 给共享查址注入 1s 延迟，使“短时限
  超时、长时限成功”在页面上可稳定复现；置 0 即即时查址。
* 无 Docker 本机：`tests/relocate_local.sh` / `tests/restore_local.sh` 把 7001 节点的
  数据目录在 7004 端口上重启（同样节点 ID 不变）。


## 运行

### Docker Compose（目标交付方式）

```bash
docker compose up --build
# 打开 http://127.0.0.1:8080
```

服务：`redis-1/2/3`(6379，宿主端口 7001-7003) → `cluster-init`（一次性组建集群并
写入样例键）→ `web`(8080)。`web` 只在集群 `cluster_state:ok` 且 16384 槽全部
分配后启动。停止并清空数据：

```bash
docker compose down -v
```

### 无 Docker 的等价环境（本仓库中实际实测用）

```bash
# 需要 redis-server / redis-cli 8.x、python3 + flask
export REDIS_SERVER=/path/to/redis-server REDIS_CLI=/path/to/redis-cli
tests/local_up.sh          # 起 7001-7003 三节点集群 + 8080 的 Flask
tests/reset_cluster.py     # 随时把槽/样例键恢复为初始状态
```

页面操作顺序：`迁移下一个键`（点一次只搬 `{account}:1000`）→ 随时在下方输入同槽
键名并发 GET → `提交槽归属` → 再读 → `重置演示` 可重复实验。

## HTTP API

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/` | 演示页面 |
| GET | `/api/status` | 阶段、槽、归属、已搬键、迁移日志 |
| GET | `/api/cluster` | 每个节点自报的槽归属 / 槽内键数 / importing-migrating 标志 |
| POST | `/api/migrate-next` | 搬下一个尚未搬的样例键（首次调用会建立 IMPORTING/MIGRATING） |
| POST | `/api/commit-slot` | 在所有节点提交槽归属到目标；未搬的键从源节点删除并返回 `dropped` |
| POST | `/api/read` | `{"keys": [...], "timeout_ms": 1500}`，并发读取，返回逐键结果 |
| POST | `/api/reset` | 恢复初始状态（槽归源节点、样例键只在源节点） |
| GET | `/healthz` | 健康检查 |

`/api/read` 每个结果含：`status`（hit/miss/timeout/error）、`value`、`error`、
`slot`、`hops`（如 `["ASK 127.0.0.1:7001","ASKING 127.0.0.1:7002"]`，换址时为
`["REDISCOVER 127.0.0.1:7001 -> 127.0.0.1:7004"]`）、`served_by`（最终应答节点）、
`connections`（该键读取新开的连接数）。`summary`
含命中/不存在/超时/错误计数、总新开连接数、耗时与时限。

## 关键实现

* `app/resp.py` — 最小 RESP2 客户端；`NodeConnection` 的每次收/发都以同一个
  绝对 deadline 为上限，`commands()` 把多条命令一次写入同一 socket（ASKING+GET）。
* `app/cluster_reader.py` — 槽归属表 + 重定向循环。ASK 不改归属、目标节点上
  `ASKING` 紧跟原 `GET`；MOVED 才更新归属。超时/错误分别收敛为 `timeout` / `error`。
  换址修复也在此：旧地址拒连后按节点 ID 经 `CLUSTER NODES` 向健康节点查新地址、
  `CLUSTER MYID` 核实、按节点 ID 合并并发查址（独立解析线程 + 各自 deadline），
  并对 `CLUSTERDOWN/TRYAGAIN/LOADING` 做时限内有限重试。
* `app/migrate.py` — `SETSLOT IMPORTING/MIGRATING`、`MIGRATE key host port 0 5000`、
  提交时目标节点先自任槽主（提升 config epoch，gossip 让其他节点接受），再逐节点
  `SETSLOT NODE`；重置时先清空旧主的槽内键、再用 IMPORTING + 自任做 epoch 提升。
* `app/demo.py` — 阶段状态机、并发批读（线程池，每键一条独立连接）、连接数统计。
* `app/web.py` — Flask 路由与 JSON API；`app/templates` + `app/static` 为单页 UI。

## 测试

```bash
python3 tests/test_resp.py        # 槽计算、RESP 编解码、ASK/MOVED 解析、时限生效
python3 tests/test_rediscovery.py # 换址读取：查新址/共用查址/长短时限/健康节点/查不到重试/ASK-MOVED/CLUSTERDOWN
python3 tests/e2e.py              # 对运行中的 demo 端到端：初始 → 只搬一键 → 提交 → 超时 → 重置
```

`tests/e2e.py` 会先用 `/api/reset` 复位，因此可反复执行。`test_rediscovery.py`
用进程内的最小 RESP2 假集群，确定性地复现拒连、gossip 滞后与慢查址，无需真实 Redis。

## 实测结果（本机无 Docker：Redis 7.0.15 三 master + Flask，真实换址；见“待补事项”）

换址方式：停掉 7001 节点、用其数据目录在 7004 端口重启，节点 ID 不变、槽归属不变，
旧端口 7001 拒连，健康节点 7002/7003 的 `CLUSTER NODES`/`CLUSTER SLOTS` 很快改为 7004。

* 换址后**短时限批读**（300 ms，查址注入 1s 延迟）：2 键均按各自 deadline 在
  301 ms 返回 `timeout`，0 连接、0 错误；批读整体不被慢查址拖到 1s。
* 随后的**长时限批读**（3000 ms）：3 键首跳均为
  `REDISCOVER 127.0.0.1:7001 -> 127.0.0.1:7004`，2 命中 1 不存在，总耗时约 1003 ms，
  读到换址前写入的原值。
* **后续批读直达新地址**：再读同节点的键，0 跳、直达 7004，单次约 0.8 ms。
* **并发共用查址**：4 个并发读（2 个 400ms 短时限、2 个 3s 长时限）同时打同一旧地址，
  只发起 **1 次**查址（`rediscover_started == 1`）；短的 2 个在 0.40s 超时，长的 2 个
  命中 7004。
* **健康节点不受影响**：归属 node2/node3 的键以 500ms 时限读取，全部 1.2ms 内直达、
  无查址、无超时。
* **查不到新地址**：种子只剩不可达的旧地址时返回带说明的 `error`，进行中查表被清空；
  恢复健康种子后下一批重新查址并命中。
* **ASK/MOVED 回归**：`tests/e2e.py` 全部 30 项检查通过（ASK→ASKING 同连接、MOVED 更新
  归属、超时/不存在分列、重置复原）。
* `test_resp.py`、`test_rediscovery.py`、`e2e.py` 三套测试全部通过。

## 待补事项 / 已知限制

* **Docker 路径未在本机实跑**：当前环境没有 docker daemon，无法执行
  `docker compose up`。`docker-compose.yml`（含 `redis-1b` 换址服务与
  `REDISCOVER_*` 环境变量）、Dockerfile、镜像标签与 `scripts/relocate-node1.sh` /
  `restore-node1.sh` 均已做 YAML/语法校验，换址语义用等价的本机 Redis 7.0.15 实测覆盖；
  仍需在有 Docker 的机器上跑一次完整 compose 链路确认容器名寻址与 IP 通告。
* 换址后节点经集群总线重新握手的短暂窗口内，目标节点可能回 `CLUSTERDOWN`：读取会在
  剩余时限内同连接有限重试，但若该窗口超过本批 deadline，仍会按 `timeout`/`error` 返回，
  下一批（窗口过后）即恢复正常。
* 容器网络中 `CLUSTER SLOTS` 返回容器 IP；页面“实际走过的节点”按地址显示该 IP。
  已用端口映射把归属名回到 node1/2/3，但逐跳路径展示的是实际 IP:port。
* 提交槽归属时，未搬的键会被删除（Redis 不允许源节点带键交出槽）。这是演示中
  “只搬一键”刻意的取舍：若需保留，应在提交前把它们也 `MIGRATE` 走。
* 演示是单进程（gunicorn 1 worker），槽归属表与阶段状态都在进程内；多 worker 时
  各 worker 会各自收到并处理 MOVED/ASK 与换址查址，语义仍正确但页面统计不是全局聚合。
* 未做鉴权/TLS；集群总线保护模式与 `protected-mode` 仅为本地演示关闭。
