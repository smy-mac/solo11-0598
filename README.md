# snapshot-relations

本地关系记录事务服务。需要 Python 3.11 或更新版本及其标准库 `sqlite3`，工作区无需安装或下载。服务只监听 IPv4 回环地址。同目录内的服务实例共享进程级文件锁，程序退出时释放锁。目录锁文件会保留供下次启动使用。

## 启动与验证

从仓根启动空库并保存实际端口。重启示例沿用同一个临时数据库。

```sh
DATA=$(mktemp -d)
python3 -B -m snapshot_relations serve --db "$DATA/relations.sqlite" --port 0 > "$DATA/ready" &
SERVER=$!
while [ ! -s "$DATA/ready" ] && kill -0 "$SERVER" 2>/dev/null; do sleep 0.1; done
PORT=$(python3 -B -c 'import json,sys; print(json.load(open(sys.argv[1]))["port"])' "$DATA/ready")
python3 -B -m snapshot_relations client --port "$PORT" <<'JSON'
{"op":"begin"}
{"op":"put","relation":"accounts","key":1,"row":{"balance":10,"note":null}}
{"op":"put","relation":"accounts","key":2,"row":{"balance":20,"note":"初始"}}
{"op":"put","relation":"labels","key":1,"row":{"label":"本地","weight":null}}
{"op":"commit","slot":1,"step":1}
JSON
```

在两个终端各运行 `python3 -B -m snapshot_relations client --port PORT`，用实际端口替换 `PORT`，并在超时前交替发送以下请求。

1. 连接 A 开启快照并读取第一页。保存回复中的 `cursor`。
   ```jsonl
   {"op":"begin"}
   {"op":"scan","relation":"accounts","lower":1,"upper":3,"limit":1}
   ```
2. 连接 B 开启事务，更新键 2 并提交。
   ```jsonl
   {"op":"begin"}
   {"op":"put","relation":"accounts","key":2,"row":{"balance":200,"note":null}}
   {"op":"commit","slot":2,"step":1}
   {"op":"collect"}
   ```
3. 连接 A 将下面的 `上一页的游标` 替换为实际字符串。第二页仍返回余额 20。试图更新同一个键时，提交得到 `WRITE_CONFLICT` 并结束 A 的事务。
   ```jsonl
   {"op":"scan","relation":"accounts","lower":1,"upper":3,"limit":1,"cursor":"上一页的游标"}
   {"op":"put","relation":"accounts","key":2,"row":{"balance":99,"note":null}}
   {"op":"commit","slot":1,"step":2}
   ```
4. 连接 B 再执行 `{"op":"collect"}` 和 `{"op":"status"}`。旧视图释放后，逻辑版本数从 4 降为 3。用 EOF 退出两个客户端。

在首次启动的终端正常停止并重启，重新查证提交凭据和当前行。预期槽 2 已确认第 1 步，键 2 的余额为 200。

```sh
kill -TERM "$SERVER"
wait "$SERVER"
python3 -B -m snapshot_relations serve --db "$DATA/relations.sqlite" --port 0 > "$DATA/ready" &
SERVER=$!
while [ ! -s "$DATA/ready" ] && kill -0 "$SERVER" 2>/dev/null; do sleep 0.1; done
PORT=$(python3 -B -c 'import json,sys; print(json.load(open(sys.argv[1]))["port"])' "$DATA/ready")
python3 -B -m snapshot_relations client --port "$PORT" <<'JSON'
{"op":"outcome","slot":2}
{"op":"begin"}
{"op":"get","relation":"accounts","key":2}
{"op":"abort"}
JSON
kill -TERM "$SERVER"
wait "$SERVER"
```

## 双进程模式（显式开启）

默认的 `serve` 对数据目录持有排他文件锁，第二个进程打开同一 `--db` 时收到 `DIRECTORY_BUSY`。对账与入账程序需要各自连接一个服务进程、共用同一份已提交历史时，为每个进程显式加上 `--shared`（等价写法：`--dual` 或 `--mode shared`）：

```sh
DATA=$(mktemp -d)
DB="$DATA/relations.sqlite"
python3 -B -m snapshot_relations serve --db "$DB" --port 0 --shared > "$DATA/a.ready" &
A=$!
python3 -B -m snapshot_relations serve --db "$DB" --port 0 --shared > "$DATA/b.ready" &
B=$!
while [ ! -s "$DATA/a.ready" ] && kill -0 "$A" 2>/dev/null; do sleep 0.1; done
while [ ! -s "$DATA/b.ready" ] && kill -0 "$B" 2>/dev/null; do sleep 0.1; done
PA=$(python3 -B -c 'import json,sys; print(json.load(open(sys.argv[1]))["port"])' "$DATA/a.ready")
PB=$(python3 -B -c 'import json,sys; print(json.load(open(sys.argv[1]))["port"])' "$DATA/b.ready")
# 对账客户端连 PA，入账客户端连 PB；两者使用同一个 $DB
kill -TERM "$A" "$B"; wait "$A" "$B"
```

锁仍在数据库同级的 `.snapshot-relations.lock` 上：默认独占启动取 `LOCK_EX`，`--shared` 取 `LOCK_SH`。多个共享进程可以并存并各自监听、各自受理读写；独占与共享任意方向争用同一目录时，后来者立即以退出码 1 失败，stderr 为 `{"ok":false,"error":"DIRECTORY_BUSY"}`，先启动者继续正常服务。进程正常退出或被 `SIGKILL` 后锁由内核释放。由旧版本创建的数据库无需迁移即可直接以 `--shared` 打开；共享视图登记表 `shared_views` 在首次共享启动时惰性创建。

双进程模式的一致性与回收约定：

- 两个进程共用同一套 `history`/`heads`/`receipts`/`state` 表与 WAL，提交仍在 SQLite 写事务内判定冲突、槽凭据和容量；写入槽（1–32）、步号凭据、32 KiB 帧、每事务 32 个暂存键、每页 64 行、8 连接等限制仍按**每个服务进程**独立适用，而 16384 主键 / 65536 版本的持久预算是两个进程共享的同一份 `state` 计数。
- 快照隔离仍是逻辑上界 `seq <= snapshot`。`begin` 把本进程视图（令牌、快照号、PID、进程启动时间）登记进 `shared_views`；`collect` 的回收前沿取**所有存活进程**注册快照的最小值。因此乙端在甲端保留游标期间的回收不会删除甲端旧游标仍需的版本，`status`/`collect` 返回的 `views` 在共享模式下包含跨进程快照。
- 进程退出（含 `SIGKILL`）后其登记行不会随内存视图一起消失；下一次 `status`/`collect` 用 `kill(pid,0)` 加 `/proc/<pid>/stat` 启动时间判定存活，立即清理死进程行（PID 复用也不会误判），无需等待 60 秒事务或 15 秒空闲超时。乙端自己的活跃视图照常保护旧版本。
- 每个进程保留各自的有序回收游标；跨进程并发回收由 `BEGIN IMMEDIATE` 串行化，删除计数与 `state.versions` 扣减在同一写事务内完成，重复遍历不会错账。

固定验收脚本 `tools/dual_scenario.py` 用原始 JSON 请求接口驱动完整事件序列：固定种子（`accounts` 键 1/2/3 余额 10/20/30、备注 `null`，`labels` 键 1 为 `old`/权重 `null`）；甲读 `[1,5)` 每页一行并保留首页游标；乙完成跨关系变更（删键 2、键 3 改 300、插键 4=40、标签改 `new`）及其提交、回收、新事务读取后，甲原游标仍读到原版本键 2/3 与 `old` 标签；两端从相同上界竞争同键只有一笔生效、异键事务分别成功；乙保留跨变更读事务与续页游标时甲在槽 8 发起下一步跨关系提交，并分别在 `partial_sql`（耐久前）与 `after_commit`（耐久后、回复前）被 `SIGKILL` 独立目录覆盖；存活乙端保留原 PID、原连接与活跃事务读完旧游标，新事务分别看到提交前状态（槽步号未推进）或完整新提交与回执（原内容重送返回原序号），随后乙提交下一步且序号连续、两关系一致，甲重新加入读到相同结果；最后验证甲旧视图存活时回收的视图一致性、甲退出后其残留视图不再阻止回收、乙旧视图仍受保护、结束乙视图后再次回收清除无用版本而墓碑头保留，并由乙写入读回新事务。

## 协议

每行一个 UTF-8 JSON 对象。请求使用 `op` 字段，响应含 `ok: true` 或 `ok: false` 与 `error`。`serve` 在完成打开和格式检查后输出 `{"port":端口}`。`client` 逐行转发，在标准输出保留每条服务回复。正常退出码为 0，启动、I/O 或客户端帧错误为 1，命令行用法错误为 2。协议错误由调用者逐条处理，客户端可继续读取下一行。超大帧、闲置超时及不完整帧会关闭连接。

| `op` | 参数与结果 |
| --- | --- |
| `begin` | 返回逻辑 `snapshot`，每连接一个事务 |
| `get` | `relation`, `key`。返回 `row`, `version`，缺失行的两项为 `null`，暂存行版本也为 `null` |
| `scan` | `relation`, `lower`, `upper`, `limit`，续页带 `cursor`。范围 `[lower, upper)`，`upper: null` 表示无上界。返回按键升序的 `rows` 和不透明 `cursor`，无后续页时游标为 `null` |
| `put` | `relation`, `key`, `row`。按关系校验完整字段并暂存 |
| `delete` | `relation`, `key`。暂存墓碑，支持删除缺失键 |
| `commit` | 非空提交带 `slot`, `step`，成功返回 `sequence` 与 `replayed`。空事务不需要参数，序号为 `null` |
| `abort` | 释放事务与暂存数据 |
| `outcome` | `slot`。查询槽的最近步号及 `sequence`，从未成功时步号为 0、序号为 `null` |
| `collect` | 删除一批已替代历史，返回 `keys`, `deleted`, `frontier`, `views`, `cursor`。`cursor: null` 表示遍历已到尾 |
| `status` | 返回提交上界 `snapshot`、逻辑键和版本数、活跃快照 `views`、写入状态及上次回收统计 |

`accounts` 的行包含 `balance`（整数）和 `note`（文本或 `null`）。`labels` 的行包含 `label`（文本）和 `weight`（整数或 `null`）。主键与整数字段为有符号 64 位整数。文本上限为 128 UTF-8 字节。暂存操作按键覆盖，写集合修订后需重新从第一页开始。游标也绑定事务、关系和范围。提交、退出、断连和超时释放读视图。命令或字段验证异常仍允许修正或终止活跃事务，进入提交处理之后，无论结果均释放该事务。

## 并发、容量与恢复

服务提供快照隔离。开始事务时登记逻辑提交上界，单次请求使用短 SQLite 读语句。原子提交在 SQLite 写事务内判定写集合冲突，跨键写偏斜允许发生。独立键可从同一快照分别提交。墓碑与重建均参与冲突判断。回收保留最旧活跃快照可见的最后版本以及更新版本，无活跃事务时使用当前提交上界。按有序键游标每批最多检查 64 个键、删除 256 个版本，下一轮可继续处理被删除上限截断的键。墓碑头始终保留。

上限为 8 个连接、32 KiB 请求帧（含换行）、每事务 32 个暂存键、每页 64 行、事务 60 秒、连接空闲 15 秒。持久预算为 16384 个主键和 65536 个版本，墓碑头同时占一个键和一个版本。`CAPACITY` 表示提交触及持久预算，仍可查询与回收。回收删除逻辑版本，SQLite 可复用腾出的页。数据库文件和 WAL 具有各自的物理开销，逻辑预算与磁盘剩余空间分别约束运行。

本地调用方协调 1 至 32 号槽的归属，每个槽从步号 1 开始，仅有一笔待确认提交。凭据只保留每槽最近一次成功提交。相同步号与规范化写集合相同会返回原序号，异内容会返回 `STEP_MISMATCH`，旧步号和跳号返回 `INVALID_STEP`。丢失响应时先重新连接查 `outcome`；确认当前步后才推进槽。如果未提交，开启新事务重读并重新确认写入意图。

服务启用 SQLite WAL 和 `synchronous=FULL`。提交确认覆盖该 SQLite 写事务中的行版本、上界和槽凭据。若写入结果不确定，实例返回 `OUTCOME_UNKNOWN_REOPEN` 并阻止继续写入。重新打开后查询凭据，再决定后续操作。启动恢复依赖 SQLite 与文件系统的持久化边界，格式不兼容或库不可读时拒绝启动。故障测试覆盖服务进程被强杀。

## 离线验证与测量

```sh
python3 -B -m unittest discover -v
python3 -B -m unittest tests.test_dual_process -v
python3 -B -m tools.workload --seed 46271 > /tmp/snapshot-relations-input.json
python3 -B tools/verify_baseline.py
python3 -B tools/verify_dual.py
```

`verify_baseline.py` 保持原有单进程验证：基线首轮预热，随后三轮独立建库，每轮装载 4096 行，三个独立客户端按波次分页、跨关系提交和回收，报告实际阶段时间、延迟样本、吞吐、回收、行数与摘要，末行是 `systems-baseline-v1` JSON。

`verify_dual.py` 是双进程固定输入的验收与测量：先运行完整 `unittest discover`（含原单进程 7 项与双进程 4 项回归），再用独立数据目录执行一轮预热和三轮实测；每轮固定两个 `serve --shared` 进程（乙端为存活端，甲端在槽 8 提交的 `after_commit` 屏障处被 `SIGKILL` 后以新进程重新加入），按上文事件顺序协调，并在 `dual-round-N.json` / 报告中逐轮记录乙端在甲保留游标期间完成的 11 个请求、以及甲被杀到重新加入之间乙端完成的 17 个续页/回收/校验/续写请求（含每个请求的耗时与成败）、两端 PID、RSS、竞争结果与回收证据。三轮与预热的最终状态摘要一致；任一事件窗口内请求失败、超过 5 秒、乙端 PID 变化或需要重连都会使报告 `passed: false`。两个 SIGKILL 屏障点（耐久前 `partial_sql` 与耐久后回复前 `after_commit`）的完整独立目录覆盖由 `tests.test_dual_process` 的子测试在每次回归中执行；锁/模式争用、既有库直开、8 连接/帧/事务/槽限制和跨进程共享容量预算也在该模块内。报告末行是 `systems-dual-v1` JSON，产物写入 `/tmp/sr-dual-*`。若环境禁止回环 TCP，双进程验收测试跳过（该模式按需求只使用本地回环 TCP），原有管道补充测试与基线测量不受影响。
