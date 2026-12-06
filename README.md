# Redis Cluster 迁槽并发读取 + 会话库淘汰策略演练

演示应用有两个演练页（同一路由 `/` 的同一页面内两个面板）：

1. **迁槽并发读取**：在槽迁移期间同时读取“已搬 / 未搬”的同槽会话键，并在页面上展示每个键
   实际走过的节点、重定向路径和本批新开的连接数。
2. **会话库淘汰策略演练（本次新增）**：值班员填写内存上限、选一条常访问样例会话，后端在
   **与迁槽集群隔离的独立本地 Redis（`drill-redis`）** 上，用同一上限、同一批带 TTL 会话和
   无 TTL 账号会话索引、同一顺序的访问与新增写入，分别试跑 `allkeys-lru` 与 `volatile-lru`；
   逐步列出实际淘汰的键、因 OOM 被拒的写入和键的访问热度；两页并发提交各用各的上限与数据；
   演练 Redis 断连时标明未完成轮次，恢复后可从干净样例重跑。

```
浏览器 ──► Flask (app/web.py) ──┬─► ClusterReader ──► redis-1/2/3 (3 master, 16384 slots)  [迁槽集群]
                                │                     ├─ ASK   : 目标节点上同一连接顺序发送 ASKING + GET
                                │                     └─ MOVED : 更新本地槽归属表，换目标重连后再读
                                └─ EvictionDrill ───► drill-redis (standalone, 6379/宿主16380)  [淘汰演练，隔离]
                                        ├─ 每轮 FLUSHALL + 同一批种子 + 同一脚本
                                        ├─ 逐步 KEYS 差分 + evicted/expired 通知 + INFO 计数三重核对
                                        └─ 后台任务 + 全局串行锁：并发页面各自独立参数/干净数据
```

* 三个迁移 master 节点由 `scripts/cluster-init.sh` 用 `redis-cli --cluster create` 组建。
* 淘汰演练的固定样例：12 个带 7200s TTL 的会话 `sess:001..sess:012`（各 4096B 固定载荷）+
  4 个无 TTL 账号索引 `acct:1001..1004:idx`；访问脚本先顺序 GET 全部 16 键，再对操作员选中的
  热样例做 4 次强化读取（它是访问阶段最后一个 GET，热度最高）；写入脚本为 24 条新 TTL 会话
  `sess:new-01..24` 与 18 条新无 TTL 账号索引 `acct:1005..1022:idx`（前 4 条穿插、后 14 条成批
  收尾，专门用来在 `volatile-lru` 耗尽 TTL 候选池时产生成批 OOM 拒写）。
* 样例 TTL 为 7200s，而整轮只跑数秒，**试跑期间不会自然到期**（结果里 `natural_expired` 恒为 0，
  订阅 `__keyevent@0__:expired` 也为空）。
* 淘汰行为全部来自真实 Redis（`CONFIG SET maxmemory-policy/maxmemory/maxmemory-samples 10`），
  没有任何模拟结果；`maxmemory-samples=10` 让小键空间下的近似 LRU 尽量接近精确 LRU。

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
写入样例键）→ `web`(8080)；以及与集群完全隔离的独立 `drill-redis`(容器 6379，宿主
端口 **16380**，仅用于淘汰策略演练，无持久化卷)。`web` 只在集群 `cluster_state:ok` 且
16384 槽全部分配、并且 `drill-redis` 健康后启动。打开 http://127.0.0.1:8080 ，页面下半部
就是「会话库淘汰策略演练」面板。停止并清空数据：

```bash
docker compose down -v
```

淘汰面板操作：页面加载后会调用 `/api/eviction/recommend` 实测 `drill-redis` 的种子占用并
自动填入推荐上限（全新容器下约 1084 KiB；也可直接点预设 `1080 KiB 推荐`）；在下拉框选一条
常访问样例会话（默认 `sess:003`，画像近 1h 访问 2480 次）→ 点「开始两轮试跑」。页面每
~0.45s 轮询任务，逐事件渲染两轮时间线、淘汰键台账、OOM 拒写、热度表和对比表。若填写的上限
连初始样例都装不下，任务以 `CAP_TOO_SMALL` 结束并给出实测占用与「采用建议上限并重跑」按钮。
两个浏览器页同时提交时，服务端用进程内全局锁把两轮试跑串行化，第二个任务显示「排队中」；
每个任务仍使用各自的上限、热样例，并在每轮开头 `FLUSHALL` + 重新播种同一批干净样例。
演练 Redis 被停掉/断连时，进行中的轮次标记为 `incomplete` 并在时间线给出断连步骤；
`docker compose restart drill-redis`（或恢复本地 6390）后点「从干净样例重跑」即可。

### 无 Docker 的等价环境（本仓库中实际实测用）

```bash
# 需要 redis-server / redis-cli 8.x、python3 + flask
export REDIS_SERVER=/path/to/redis-server REDIS_CLI=/path/to/redis-cli
tests/local_up.sh          # 起 7001-7003 三节点集群 + 6390 独立演练 Redis + 8080 的 Flask
tests/reset_cluster.py     # 随时把槽/样例键恢复为初始状态（迁槽演示）
python3 tests/test_eviction.py   # 淘汰演练全套自测（自动拉起临时 Redis，需 REDIS_SERVER）
```

`tests/local_up.sh` 现在会同时启动演练 Redis（端口可用 `DRILL_PORT` 改，默认 6390，
节奏用 `DRILL_STEP_DELAY_MS`），并把 `DRILL_REDIS_HOST/PORT` 传给 Flask。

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
| GET | `/api/eviction/catalog` | 12 条可选常访问样例会话、固定样例设计、默认/预设上限 |
| GET | `/api/eviction/health` | 演练 Redis 可达性、版本、当前 maxmemory/policy、是否有任务持锁 |
| GET | `/api/eviction/recommend` | 加锁实测种子占用，返回校准过的推荐上限（`recommended_cap_bytes/kib`）；忙时 `ok:false,busy:true` |
| POST | `/api/eviction/run` | `{"cap_bytes":1110016,"hot_key":"sess:003","step_delay_ms":60}` → `202 {"job_id"}`；也接受 `cap_value`+`cap_unit` |
| GET | `/api/eviction/jobs/<id>` | 任务快照：状态、预检、逐事件时间线、两轮结果、对比结论 |
| GET | `/api/eviction/jobs` | 最近任务摘要 |
| POST | `/api/eviction/reset` | 锁外清理演练 Redis（`maxmemory 0` + `FLUSHALL`）；有任务运行时返回失败 |
| GET | `/eviction` | 同一演练页的别名路由 |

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
* `app/drill.py`（新增）— 淘汰演练核心：固定样例/脚本构造、`DrillClient`（复用
  `app/resp.py` 的 RESP 编解码）、`EvictionWatcher`（独立连接订阅
  `__keyevent@0__:evicted/expired`）、`EvictionJob` 与 `EvictionDrill`（任务注册表 +
  全局串行锁 + 后台线程）。每轮：复位配置 → `FLUSHALL` → 播种同一批键 → 预检上限 →
  `CONFIG SET maxmemory-policy/maxmemory/maxmemory-samples 10` → 访问阶段（真实 GET，
  记录最近访问序号并在访问后立刻采集 `OBJECT IDLETIME` 热度快照）→ 写入阶段（逐笔 SET，
  捕获 OOM 错误）→ 每步用 `KEYS *` 前后差分得到实际淘汰键、用 `INFO` 记录占用与累计
  `evicted_keys` → 收尾再对账一次。断连收敛为轮次 `incomplete`，并尝试重建连接跑第二轮。
* `app/static/eviction.js`（新增）— 面板交互：目录/推荐/健康加载、表单与预设、任务轮询、
  逐事件时间线、淘汰台账、OOM 拒写、热度表、两轮对比与三类横幅（上限过小/断连/完成）；
  每个页面只轮询自己的 `job_id`。`app/static/style.css` 追加面板样式；`index.html` 在原页
  下半部加入该面板（原迁槽面板与 `app.js` 不变）。

## 淘汰策略演练：怎么读结果

* **对比口径完全一致**：两轮的上限字节数、种子键名/值/TTL、访问序列（23 步，含热样例 4 次
  强化）、写入序列（42 笔）和步间节奏全部由同一个 `build_script(hot_key)` 生成。
* **三类证据互相对账**：逐步 `KEYS` 差分（权威的“这一步少了哪些键”）、Pub/Sub 淘汰事件、
  `INFO stats` 的 `evicted_keys` 轮次差值；自测中断言三者计数完全相等。
* **策略差异的预期形态（校准档 1084 KiB，全新 Redis 8.12.1）**：`allkeys-lru` 会把无 TTL
  账号索引也按 LRU 淘汰且写入全部成功；`volatile-lru` 只淘汰带 TTL 的会话键（校准档下 36 个
  TTL 键被全部淘汰），账号索引一个不淘汰，随后收尾的无 TTL 索引写入因候选池耗尽收到
  `OOM command not allowed`。上限调高到 ~1280 KiB 以上时两轮都可能零淘汰（页面会提示“上限
  较充裕，可调低”）；上限低于播种占用时任务直接 `CAP_TOO_SMALL` 并给出建议值。
* **并发隔离**：共享同一个 `drill-redis` 实例与 `maxmemory`（这是 Redis 的进程级限制），
  因此用全局锁把整次任务（两轮）串行化；排队中的页面显示“排队中”，但任务参数、结果对象、
  每轮开头的干净播种彼此独立，两个页面各得各的上限与数据。

## 测试

```bash
python3 tests/test_resp.py     # 槽计算、RESP 编解码、ASK/MOVED 解析、时限生效
python3 tests/e2e.py           # 对运行中的 demo 端到端：初始 → 只搬一键 → 提交 → 超时 → 重置
# 淘汰演练自测：自动拉起临时 redis-server（也可用 PATH 中的 redis-server），
# 覆盖策略差异、并发隔离、上限过小+建议重跑、断连标记+恢复重跑、Flask HTTP 路由。
REDIS_SERVER=/path/to/redis-server python3 tests/test_eviction.py
```

`tests/e2e.py` 会先用 `/api/reset` 复位，因此可反复执行。`tests/test_eviction.py`
在迁槽集群（7001-7003）在线时还会用 Flask test_client 跑 HTTP 段；集群不在线时
自动跳过该段（淘汰服务本身只依赖演练 Redis）。

## 实测结果（本机，Redis 8.12.1 官方源码编译，与 compose 镜像同版本；3 master 集群 + 独立演练 Redis + Flask 3.1.3）

迁槽部分（回归核对，`tests/test_resp.py` 全过、`tests/e2e.py` 全部 check passed）：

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

淘汰策略演练部分（`tests/test_eviction.py` 全套 **all eviction-drill checks passed**，
exit 0；共 40+ 项断言）：

* **策略差异（全新临时实例，推荐上限 1,110,016 B ≈ 1084 KiB，热样例 `sess:003`，
  步间 12 ms）**：
  - `allkeys-lru`：实际淘汰 **46** 键（36 个 TTL 会话 + **10/11 个无 TTL 账号索引**），
    OOM 拒写 **0**；逐步 KEYS 差分台账 = `INFO evicted_keys` 差值 = Pub/Sub
    `evicted` 事件数，三者均为 46。
  - `volatile-lru`：实际淘汰 **36** 键且**全部是带 TTL 会话**（12 个初始 + 24 个新会话
    全部被回收），无 TTL 账号索引淘汰数 **0**（成功写入的 12 个索引全部存活）；
    尾部 10 笔无 TTL 索引写入（`acct:1013..1022`，第 56–65 步）收到真实
    `OOM command not allowed`，拒写 **10** 次；三类计数对账均为 36。
  - 两轮 `expired_keys` 差值与 `:expired` 事件均为 0（样例未自然到期）；访问后热度快照
    各 16 行，`sess:003` 以最近访问步骤 23（最后一个强化 GET）排在最热，
    `OBJECT IDLETIME` 与脚本顺序一致。
* **并发隔离**：两个作业同时提交到同一演练实例（各自新临时实例）——紧上限作业
  （1084 KiB，热样例 `sess:009`）照常产出策略对比；8 MiB 宽松作业（热样例 `sess:001`）
  两轮淘汰 0、拒写 0；两个作业的 `job_id`、参数、事件流、轮次结果完全独立，服务端锁保证
  串行与每轮干净播种。
* **上限过小提示与重跑**：64 KiB 提交 → 任务终态 `error/CAP_TOO_SMALL`，错误信息给出
  实测播种占用（该预热实例 1092.6 KiB，含进程基线约 787 KiB、样例数据约 233 KiB）与
  建议值 1184 KiB；预检后演练 Redis 被清理（`DBSIZE=0`、`maxmemory=0`）；用建议值重跑
  → `completed`，`volatile-lru` 淘汰 34 键。
* **断连与恢复**：以 260 ms 慢节奏运行并在第 6 个事件后 `kill -9` 演练 Redis →
  任务终态 `incomplete`：`allkeys-lru` 轮标记 `incomplete`（“connection closed by
  Redis”），`volatile-lru` 轮标记未执行（“Connection refused”），时间线含断连错误步；
  同端口重启 Redis 后 `/api/eviction/health` 恢复 ok，提交新作业（1080 KiB）→ 两轮均
  `completed`（从干净样例重跑）。
* **真实 Web 栈（`tests/local_up.sh` 起的 8080 Flask + 6390 演练 Redis）HTTP 实测**：
  `/api/eviction/catalog`（12 样例）、`/health`（8.12.1）、`/recommend`、`/run`
  （202 + job_id）、轮询、静态 `eviction.js/style.css` 与 `/`、`/eviction` 均 200；
  一次 1132 KiB / 30 ms 节奏的线上作业：allkeys 淘汰 41（含 8 个索引）/0 拒写 /
  2298 ms，volatile 淘汰 36 个 TTL / 0 索引 / 5 次 OOM / 2287 ms，计数与订阅一致。
* **浏览器运行时冒烟（jsdom 加载真实 8080 页面 + 真实 `eviction.js`）**：12 个样例填充、
  推荐上限自动填入；提交后渲染 2 张轮次卡、7 行对比表、4 条结论、每轮 16 行热度表、
  每轮 67 条时间线事件、22 条淘汰台账、88 个淘汰 chip，无任何 JS 运行时错误；预设按钮
  改值生效；在被反复压测、基线升高的 6390 上用静态 1080 提交时，页面正确渲染
  `CAP_TOO_SMALL` 横幅与「采用建议上限」按钮（DOM 点击链路验证通过）。
* `python3 tests/test_resp.py`、`python3 tests/e2e.py`、`python3 tests/test_eviction.py`
  均通过；`node --check app/static/eviction.js` 语法通过；`docker-compose.yml` 经
  YAML 解析校验，6 个服务与依赖关系正确，`tests/local_up.sh`、`tests/start_web.sh`
  `sh -n` 通过。

## 待补事项 / 已知限制

* **Docker Compose 仍未在本机实跑**：当前开发容器内没有 `docker/podman/nerdctl` 也没有
  docker socket，无法执行 `docker compose up --build`。已做的等价验证是：用官方
  `redis-8.12.1` 源码（与 compose 钉的 `redis:8.12.1-alpine` 同版本）本地编译出
  `redis-server/redis-cli`，按 `docker-compose.yml` 的拓扑与环境变量用 `tests/local_up.sh`
  起齐 3 节点集群 + 独立演练 Redis + Flask（依赖仅 flask/gunicorn，新代码只用标准库与既有
  RESP 客户端，镜像构建无需新增依赖），并完成 HTTP 与 jsdom 冒烟。在有 Docker 的机器上仍应
  跑一次 `docker compose up --build` 做最终确认（重点：容器名 `drill-redis` 解析、
  `depends_on: service_healthy` 顺序、Alpine jemalloc 下 `used_memory` 与本机 libc 构建的
  小幅差异——页面的 recommend/预检/建议上限机制正是为吸收该差异设计的）。
* **maxmemory 是 Redis 进程级限制**：演练 Redis 是全页共享的单实例，因此多页并发采用
  服务端串行锁（第二页显示排队），而不是多实例并行；每个任务的上限与数据互不影响。若要
  真正并行跑多个任务，需要为每个任务起独立 Redis（如按 job 动态起容器或多端口池）。
* Redis 的 LRU 是近似算法（`maxmemory-samples` 默认 5，本演练设为 10；键空间仅数十个，
  顺序基本贴合脚本热度，但同秒访问的键在秒级 LRU 时钟下可能并列）。页面如实展示 Redis
  实际淘汰结果，并用“脚本最近访问序号 + `OBJECT IDLETIME`”双重标注热度，不保证与脚本顺序
  逐键一致——这正是要向值班员展示的真实行为。
* 演练固定使用 4096B 定长载荷与固定样例/脚本（`app/drill.py` 顶部常量可改）；这是为了
  两轮严格同构和阈值可校准，不是通用会话压测工具。
* 容器网络中迁槽集群 `CLUSTER SLOTS` 返回容器 IP；页面“实际走过的节点”按地址显示该 IP。
  已用端口映射把归属名回到 node1/2/3，但逐跳路径展示的是实际 IP:port。
* 提交槽归属时，未搬的键会被删除（Redis 不允许源节点带键交出槽）。这是迁移演示中
  “只搬一键”刻意的取舍：若需保留，应在提交前把它们也 `MIGRATE` 走。
* 演示是单进程（gunicorn 1 worker / 本地 `flask run`），迁槽归属表、演练任务注册表与
  串行锁都在进程内；多 worker 时淘汰任务锁不跨进程（可能并发操作同一 drill-redis），
  部署仍保持 1 worker（compose 已是 `--workers 1 --threads 8`）。
* 未做鉴权/TLS；集群总线保护模式与 `protected-mode` 仅为本地演示关闭；`drill-redis`
  仅绑定 compose 网络并把 16380 映射到宿主，请勿直接暴露到公网。
