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
`slot`、`hops`（如 `["ASK 127.0.0.1:7001","ASKING 127.0.0.1:7002"]`）、
`served_by`（最终应答节点）、`connections`（该键读取新开的连接数）。`summary`
含命中/不存在/超时/错误计数、总新开连接数、耗时与时限。

## 关键实现

* `app/resp.py` — 最小 RESP2 客户端；`NodeConnection` 的每次收/发都以同一个
  绝对 deadline 为上限，`commands()` 把多条命令一次写入同一 socket（ASKING+GET）。
* `app/cluster_reader.py` — 槽归属表 + 重定向循环。ASK 不改归属、目标节点上
  `ASKING` 紧跟原 `GET`；MOVED 才更新归属。超时/错误分别收敛为 `timeout` / `error`。
* `app/migrate.py` — `SETSLOT IMPORTING/MIGRATING`、`MIGRATE key host port 0 5000`、
  提交时目标节点先自任槽主（提升 config epoch，gossip 让其他节点接受），再逐节点
  `SETSLOT NODE`；重置时先清空旧主的槽内键、再用 IMPORTING + 自任做 epoch 提升。
* `app/demo.py` — 阶段状态机、并发批读（线程池，每键一条独立连接）、连接数统计。
* `app/web.py` — Flask 路由与 JSON API；`app/templates` + `app/static` 为单页 UI。

## 测试

```bash
python3 tests/test_resp.py     # 槽计算、RESP 编解码、ASK/MOVED 解析、时限生效
python3 tests/e2e.py           # 对运行中的 demo 端到端：初始 → 只搬一键 → 提交 → 超时 → 重置
```

`tests/e2e.py` 会先用 `/api/reset` 复位，因此可反复执行。

## 实测结果（本机，Redis 8.12.1，3 master；见下方“待补事项”关于 Docker）

* 初始 8 键并发：8 次读取共 8 条连接，全部直达 node1，3.7 ms。
* 只搬 `{account}:1000` 后 8 键并发：15 条连接（已搬键/目标侧键各 1 条到源 + 1 条
  到目标），已搬键路径为 `ASK → ASKING`，仍留在源节点的 `{account}:1001` 直达源；
  其余落到目标节点的键同样走 `ASK → ASKING`；5.0 ms；槽归属仍显示 node1。
* 提交后：8 键首次并发出现 `MOVED`（部分键在并发中已被其他请求更新归属后直达），
  14 条连接；未搬的 `{account}:1001` 被删除并在响应 `dropped` 中列出；第二次并发
  8 条连接、无重定向、直达 node2。
* 超时：暂停 node1（2.5 s，WRITE+READ 全暂停）后以 250 ms 时限读 8 键 → 8 个
  `timeout`、0 个 `miss`/`error`，总耗时 254 ms；在“已搬键触发 ASK 到被暂停的
  node2”场景以 300 ms 时限读 2 键 → 1 个 `timeout`（连接数 2，中间停在 ASK 之后）、
  1 个 `hit`（留在源节点），总耗时 302 ms。单个键不存在时正常报 `miss`。
* `python3 tests/test_resp.py` 与 `python3 tests/e2e.py` 全部通过。

## 待补事项 / 已知限制

* **Docker 未能实跑**：当前开发容器内没有 docker/daemon，`docker-compose.yml`、
  Dockerfile 与镜像标签（`redis:8.12.1-alpine`、`python:3.12-slim`）已按官方
  registry 校验，但完整链路需在有 Docker 的机器上执行一次 `docker compose up --build`
  验证（尤其容器内节点地址与 `CLUSTER SLOTS` 返回的容器 IP 的映射）。
* 容器网络中 `CLUSTER SLOTS` 返回容器 IP；页面“实际走过的节点”按地址显示该 IP。
  已用端口映射把归属名回到 node1/2/3，但逐跳路径展示的是实际 IP:port。
* 提交槽归属时，未搬的键会被删除（Redis 不允许源节点带键交出槽）。这是演示中
  “只搬一键”刻意的取舍：若需保留，应在提交前把它们也 `MIGRATE` 走。
* 演示是单进程（gunicorn 1 worker），槽归属表与阶段状态都在进程内；多 worker 时
  各 worker 会各自收到并处理 MOVED/ASK，语义仍正确但页面统计不是全局聚合。
* 未做鉴权/TLS；集群总线保护模式与 `protected-mode` 仅为本地演示关闭。
