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
python3 -B -m tools.workload --seed 46271 > /tmp/snapshot-relations-input.json
python3 -B tools/verify_baseline.py
```

基线首轮预热，随后三轮独立建库，每轮装载 4096 行。三个独立客户端按波次执行分页、跨关系提交和回收。报告列出实际阶段时间、延迟样本、吞吐、回收、行数和摘要。`peak_rss` 是三个实测服务进程的单进程全生命周期峰值最大值，由父进程 `wait4` 取得。报告末行是 `systems-baseline-v1` JSON，编译产物、数据库、日志、每轮样本及摘要写入报告所列临时目录。若环境禁止回环 TCP，验证装置以匿名管道执行补充测试与测量，报告标记 TCP 检查失败并非零退出。补充测量的传输方式随报告记录。
