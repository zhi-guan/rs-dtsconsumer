# dts-consumer 使用文档

`dts-consumer` 订阅阿里云 DTS 中的 MySQL 数据变更，把关心的表的变更转换成 JSON，然后通过以下**两种模式之一**推送给下游：

| 模式 | 启用条件 | 推送方式 |
| --- | --- | --- |
| **Redis 队列模式**（推荐） | 配置了非空的 `send_queue` | `RPUSH <send_queue> <JSON>` 到 `redis_host` 上的 Redis |
| **HTTP 模式** | `send_queue` 未配置或为空 | `POST <send_url>`，请求体为 JSON |

两种模式推送的 JSON **完全相同**，只是送达方式不同。它是 Java 版 `DTS_Consumer-1.5-SNAPSHOT-jar-with-dependencies.jar` 的替代品：配置文件、数据格式、Redis 位点格式都相同。

---

## 1. 安装（Debian 13）

从 GitHub Releases 下载对应架构的文件（`amd64` 适用于常见 x86_64 服务器，`arm64` 适用于 ARM 服务器）。可以用 `dpkg --print-architecture` 查看服务器架构。

### 方式一：deb 包（推荐）

```shell
sudo apt install ./dts-consumer_<版本>_debian13_amd64.deb
```

安装内容：

| 路径 | 说明 |
| --- | --- |
| `/usr/bin/dts-consumer` | 程序（单文件，无其他运行时依赖，不需要 Java） |
| `/usr/lib/systemd/system/dts-consumer@.service` | systemd 服务模板，一个配置文件对应一个实例 |
| `/etc/dts-consumer/example.config.sample` | 配置示例 |
| `/usr/share/doc/dts-consumer/` | 本文档和 README |

### 方式二：tar.gz

```shell
tar xzf dts-consumer-<版本>-debian13-amd64.tar.gz
cd dts-consumer-<版本>-debian13-amd64
./dts-consumer xxx.config
```

---

## 2. 快速开始

```shell
sudo cp /etc/dts-consumer/example.config.sample /etc/dts-consumer/member.config
sudo vi /etc/dts-consumer/member.config          # 填写 DTS 账号、Redis、推送目标，见第 3 节
sudo systemctl enable --now dts-consumer@member   # 实例名 = 配置文件名（不含 .config）
journalctl -u dts-consumer@member -f              # 或 tail -f <log_path>
```

同一台机器可以运行多个实例，每个实例一个配置文件，例如 `dts-consumer@member`、`dts-consumer@order`。
**注意：不同实例的 `save_point_key` 必须不同**，否则会互相覆盖消费位点。

不使用 systemd 时直接运行：

```shell
dts-consumer /path/to/xxx.config
```

---

## 3. 配置文件

格式与 Java 版相同（Java `.properties`）：`key=value`，`#` 开头为注释。

| 配置项 | 必填 | 说明 |
| --- | --- | --- |
| `redis_host` | 是 | Redis 地址。用于保存消费位点；队列模式下也是推送目标 |
| `redis_port` | 否 | **不生效**，固定连接 6379（与 Java 版一致，Java 版使用 `new Jedis(host)` 忽略了端口） |
| `redis_auth` | 否 | Redis 密码，为空则不认证 |
| `save_point_key` | 是 | 在 Redis 中保存消费位点的 key，每个实例必须唯一 |
| `username` | 是 | DTS 订阅账号 |
| `password` | 是 | DTS 订阅账号密码 |
| `sid_name` | 是 | DTS 消费组 ID（登录用户名会拼成 `<username>-<sid_name>`） |
| `group_name` | 是 | DTS 消费组 ID（一般与 `sid_name` 相同） |
| `topic` | 是 | DTS 订阅 Topic |
| `broker_url` | 是 | DTS 网络地址 `host:port`，建议使用 VPC 地址 |
| `initial_checkpoint_name` | 首次启动必填 | 起始消费时间（Unix 时间戳，**秒**）。只在 Redis 中没有位点时使用，见第 6 节 |
| `focus_tables` | 是 | 需要推送的表名，逗号分隔，见第 5 节 |
| `focus_bus_ids` | 否 | 只推送 `bus_id` 列（变更后的值）在列表中的记录，逗号分隔，见第 5 节 |
| `send_queue` | 二选一 | Redis 队列名。**非空即使用队列模式**，此时 `send_url` 不生效 |
| `send_url` | 二选一 | HTTP 推送地址，`send_queue` 为空时使用 |
| `log_path` | 是 | 日志文件路径，见第 7 节 |
| `log_level` | 否 | 仅 Rust 版：`error` / `warn` / `info`（默认）/ `debug` / `trace`，见第 7 节 |
| `kafka.*` | 否 | 仅 Rust 版：以 `kafka.` 开头的项去掉前缀后原样传给 librdkafka，一般不需要 |

**书写注意事项**（与 Java 版行为相同）：

* 文件按 ISO-8859-1 读取，**不要写中文**（例如中文表名永远不会匹配）。
* 值**末尾的空格会保留**：`focus_tables=a,b␠` 中最后一个表名是 `b␠`，会匹配不到。`=` 后面的空格会被忽略。
* 逗号分隔的列表**不会去掉空格**：`a, b` 中第二个表名是 ` b`。

示例：

```properties
redis_host=10.0.0.5
redis_auth=xxxx
save_point_key=dts_checkpoint_member

username=dts_user
password=xxxx
sid_name=dtsxxxxxxxx
group_name=dtsxxxxxxxx
topic=cn_shenzhen_vpc_xxxxxxxx_version2
broker_url=dts-cn-shenzhen-vpc.aliyuncs.com:18003

initial_checkpoint_name=1748241090
focus_tables=rb_user_setting,rb_sign_log

# 二选一：
send_queue=dts_member_changes
#send_url=http://10.0.0.8/api/dts/receive

log_path=/var/log/dts-consumer/member.log
```

---

## 4. 两种推送模式

### 4.1 模式选择规则

```text
send_queue 已配置且非空  →  Redis 队列模式（send_url 被忽略）
否则                      →  HTTP 模式（使用 send_url）
两者都没有                →  遇到第一条需要推送的记录时报错退出
```

| | Redis 队列模式 | HTTP 模式 |
| --- | --- | --- |
| 推送动作 | `RPUSH send_queue <JSON>` | `POST send_url`，body 为 `<JSON>` |
| 推送目标 | 与位点相同的 Redis（`redis_host`） | 任意 HTTP/HTTPS 接口 |
| 下游如何接收 | 从 list 左侧取：`BLPOP`/`LPOP` | 实现一个接口 |
| 判定成功 | Redis 返回成功 | HTTP 200 **且** 响应体为 `{"errorcode":0,...}` |
| 超时 | 2 秒 | 连接/读/写各 10 秒 |
| 速度 | 快（本地测试约 1 万条/秒） | 取决于接口响应时间，逐条同步发送 |
| 下游宕机时 | 不影响（数据在 Redis 中堆积） | 推送失败 → 程序退出 → systemd 重启后重试 |
| 推荐场景 | 默认选择 | 下游无法访问 Redis 时 |

两种模式都是**逐条、按顺序**推送：上一条成功后才处理下一条，所以同一行数据的多次变更会按发生顺序送达。

### 4.2 Redis 队列模式

每条记录执行一次：

```text
RPUSH <send_queue> '{"optType":"UPDATE","record_ID":214401038,"fields":"{...}","recordTimestamp":1748241090,"table":"rb_user_setting"}'
```

下游消费示例（按先进先出取出）：

```shell
redis-cli BLPOP dts_member_changes 0
```

```python
import json, redis
r = redis.Redis(host="10.0.0.5", password="xxxx")
while True:
    _, raw = r.blpop("dts_member_changes")
    msg = json.loads(raw)
    fields = json.loads(msg["fields"])      # fields 是字符串，需要再解析一次
    print(msg["table"], msg["optType"], fields.get("id", {}).get("AF"))
```

如果下游消费变慢，数据会在 Redis list 中堆积，需要留意 Redis 内存（`LLEN <send_queue>`）。

### 4.3 HTTP 模式

每条记录发送一次请求：

```http
POST /api/dts/receive HTTP/1.1
Content-Type: application/json; charset=utf-8

{"optType":"UPDATE","record_ID":214401038,"fields":"{...}","recordTimestamp":1748241090,"table":"rb_user_setting"}
```

**接口必须返回 HTTP 200，并且响应体是 JSON 对象、其中 `errorcode` 为整数 0**，例如：

```json
{"errorcode": 0, "errormsg": "ok"}
```

以下任一情况都视为推送失败，程序会记录日志并以退出码 255 退出：

| 情况 | 日志 |
| --- | --- |
| 网络错误或超时（10 秒） | 错误原因 |
| HTTP 状态码不是 200（包括 201、204） | `推送表:…` `发送数据:…` `非http200返回值:<状态码>` |
| 响应体不是 JSON 对象 | `业务执行异常，主动退出` |
| 响应中没有 `errorcode` | `推送表:…` `发送数据:…` `业务返回内容异常:<响应体>` |
| `errorcode` 不是整数（如 `"0"`、`0.0`）或不为 0 | `业务状态码异常:<响应体>` / `业务执行异常，主动退出` |

退出后由 systemd 在 5 秒后重启，从上一个位点重新推送（见第 6 节），所以**下游接口出错期间不会丢数据，但会不断重启重试**。
接口需要保证：能处理重复数据；对无法处理的数据也要返回 `errorcode: 0`（否则会一直卡在这条数据上）。

---

## 5. 推送的数据格式

### 5.1 外层字段

```json
{
  "optType": "UPDATE",
  "record_ID": 214401038,
  "fields": "{\"id\":{\"BF\":\"1\",\"AF\":\"1\"},\"bus_id\":{\"BF\":\"1\",\"AF\":\"1\"},\"edit_time\":{\"BF\":\"1495510218\",\"AF\":\"1495510219\"}}",
  "recordTimestamp": 1748241090,
  "table": "rb_user_setting"
}
```

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `optType` | 字符串 | 操作类型：`INSERT` / `UPDATE` / `DELETE` |
| `record_ID` | 整数 | DTS 记录 ID（在订阅中唯一） |
| `fields` | **字符串** | 各列的变更前后值，是一段 JSON 文本，**需要再解析一次** |
| `recordTimestamp` | 整数 | 变更在源库发生的时间（binlog 时间，Unix 秒） |
| `table` | 字符串 | 表名（不含库名） |

外层字段的顺序固定为上面示例中的顺序（与 Java 版相同）。下游请按 JSON 解析，不要依赖字段顺序或空格。

### 5.2 `fields` 的内容

`fields` 解析后是 `列名 → {"BF": 变更前的值, "AF": 变更后的值}`：

| 操作 | BF | AF |
| --- | --- | --- |
| `INSERT` | 无 | 有 |
| `UPDATE` | 有 | 有 |
| `DELETE` | 有 | 无 |

* 所有值都是**字符串**（数字也是 `"123"`）。
* 值为 SQL `NULL` 时，对应的 `BF`/`AF` **不出现**；如果前后都是 NULL，就是空对象 `{}`。
* UPDATE 通常会带上**所有列**（MySQL `binlog_row_image=FULL`，RDS 默认值），不只是改动的列。判断某列是否变化请比较 `BF` 和 `AF`。

各类型列的值格式：

| MySQL 类型 | 示例 |
| --- | --- |
| 整数类型、BIT | `"123"`、`"-5"` |
| DECIMAL | `"12.50"` |
| FLOAT / DOUBLE | `"3.14"`、`"1.0E7"`、`"-174.13528442382812"`（Java `Double.toString` 格式） |
| CHAR / VARCHAR / TEXT | 原始字符串（按列字符集解码） |
| JSON / ENUM / SET | 文本形式 |
| DATE | `"2024-01-02"` |
| DATETIME | `"2024-01-02 03:04:05"`，有微秒时为 `"2024-01-02 03:04:05.000120"` |
| TIMESTAMP | Unix 秒 + 6 位微秒：`"1700000000.000000"` |
| TIME | `"03:04:05"`、`"-838:59:59"` |
| YEAR | `"2024"` |
| BLOB / BINARY / GEOMETRY | `"recordprocessor.FieldValue@1b6d3586"` —— **不包含真实数据**（Java 版的历史行为，原样保留） |

### 5.3 哪些变更会被推送

依次判断：

1. ≤48 字节的 DTS 心跳消息：跳过。
2. DDL（建表、改表等）：跳过。
3. 表名不在 `focus_tables` 中：跳过。表名精确匹配、区分大小写、不含库名，所以**不同库中同名的表都会推送**。
4. 配置了 `focus_bus_ids` 时：只推送 `bus_id` 列**变更后**的值（`AF`）在列表中的记录。因此：
   * 没有 `bus_id` 列的表，所有记录都不推送；
   * **DELETE 没有 AF，所以不会推送**（除非列表中写了 `null`）。

被跳过的记录同样会计入位点（见第 6 节）。

---

## 6. 消费位点与重启恢复

### 6.1 位点如何保存

位点记录的是**最后一条处理完的记录**（已推送成功，或被过滤跳过），格式与 Java 版相同：

```text
SET <save_point_key> "<recordTimestamp>@<record_ID>@<topic>-0"
例：1748241090@214401038@cn_shenzhen_vpc_xxxxxxxx_version2-0
```

写入时机：

* 每处理 50 条记录（包括被过滤掉的），与 Java 版相同；
* 正常停止时（`systemctl stop` / Ctrl+C）；
* 连续 5 秒没有新数据、且有未保存的进度时；
* DTS 连接出错、重连之前；
* 推送失败或遇到无法处理的数据、程序退出之前。此时写入的是**失败那条之前**的位置，重启后会从失败的那条重新推送。

后四项是 Rust 版新增的。由于格式没有变化，切回 Java 版时可以直接沿用这个位点。日志中会出现 `save point <位点>`。

### 6.2 启动时从哪里开始消费

```text
Redis 中有 save_point_key  →  从位点中的时间戳开始
否则                        →  从 initial_checkpoint_name 的时间戳开始
```

程序会定位到该时间戳（秒）**之后的第一条记录**开始消费。

### 6.3 重复数据

位点只精确到秒，所以重启或重连后，**位点那一秒内的记录会再推送一次**（包括位点那条记录本身）：

* 正常停止后再启动、程序推送失败退出后被重启：重复的只有这一秒内的记录；
* DTS 连接出错（包括主备切换）后重连：从**最后处理的记录**的时间戳继续，同样只重复这一秒内的记录；
* 进程被 `kill -9`、机器断电等无法保存位点的情况：最多会重复上次保存之后的 49 条记录。

Java 版的行为不同：位点只在每 50 条时保存；重连时会回到**本次启动时的起始位点**，进程运行时间越长，重复的数据越多。

所以下游必须能**处理重复数据**，例如按 `record_ID` 去重，或者让写入是幂等的。程序不会丢数据：推送失败时位点不会越过失败的记录。

### 6.4 手动指定消费位置

```shell
# 从某个时间点重新消费（例如 2025-05-26 14:31:30 = 1748241090）
systemctl stop dts-consumer@member
redis-cli -h <redis_host> -a <redis_auth> SET dts_checkpoint_member 1748241090
systemctl start dts-consumer@member

# 或者删除位点，改用配置中的 initial_checkpoint_name
redis-cli -h <redis_host> -a <redis_auth> DEL dts_checkpoint_member
```

时间戳应在 DTS 订阅的数据范围内。如果无法定位，日志中会出现 `seek timestamp ... failed`，程序每 10 秒重试一次。

---

## 7. 日志

* 文件日志写入 `log_path`，默认记录 INFO 及以上级别（可用 `log_level` 调整，见下），格式与 Java 版相同：
  `2025-05-26 14:31:30  [ main:1234 ] - [ INFO ]  消息`
* 每天第一次写日志时，前一天的文件重命名为 `<log_path>_yyyy-MM-dd.log`。**旧日志不会自动删除**，可以配置定时清理：
  `find /var/log/dts-consumer -name '*.log_*.log' -mtime +30 -delete`
* 同样的内容也会输出到标准输出（systemd 下可以用 `journalctl -u dts-consumer@<实例>` 查看）。
* 日志目录不存在时会自动创建。

**日志级别 `log_level`**（仅 Rust 版，文件和标准输出同时生效，修改后需重启）：

| 值 | 内容 |
| --- | --- |
| `error` / `warn` | 只记录错误 / 警告及以上 |
| `info`（默认） | 与 Java 版相同 |
| `debug` | 另外记录：每条从 DTS 取出的记录（Kafka offset、记录 ID、操作类型、库表名、各列变更前后值）及处理结果（推送，或跳过及原因）；每次推送的请求（URL / 队列名、推送数据）和结果（HTTP 状态码、响应体、耗时；队列模式为 RPUSH 后的队列长度）；每 50 条的定期位点；librdkafka 的调试输出 |
| `trace` | 再加上 DTS 每隔几毫秒发送的 HEARTBEAT 记录、HTTP / Redis 客户端库自身的日志，量很大 |

`debug` 用于排查问题，数据量大时日志增长很快（每条记录一行，推送的记录再加两行），排查完请改回 `info`。
排查 DTS 连接问题时可以再加上 `kafka.debug=broker,protocol,security`，librdkafka 的连接细节会以 DEBUG 级别输出（需 `log_level=debug`）。

示例（`log_level=debug`）：
```
DEBUG kafka offset 67886: record [id=67886, op=UPDATE, object=db.rb_card_user, table=rb_card_user, sourceTimestamp=1796897624] -> send, fields {"id":{"BF":"1","AF":"1"},...} (dts_consumer::EtlRecordProcessor)
DEBUG POST http://xxx/dts 推送表:rb_card_user 数据:{"optType":"UPDATE","record_ID":67886,...} (dts_consumer::Sink)
DEBUG POST http://xxx/dts -> HTTP 200 in 35ms, 返回:{"errorcode":0,"errormsg":"ok"} (dts_consumer::Sink)
DEBUG kafka offset 67890: record [id=67890, op=INSERT, object=db.rb_sign_log, table=rb_sign_log, ...] -> skip: table not in focus_tables, fields {...} (dts_consumer::EtlRecordProcessor)
```

常见日志：

| 日志 | 含义 |
| --- | --- |
| `启动checkponit:<位点>` | 本次启动使用的位点 |
| `RecordGenerator:first start, checkpoint ...` | 已连上 DTS，开始消费 |
| `EtlRecordProcessor: haven't receive records from generator for  5s` | 5 秒内没有新数据（正常，业务空闲时会持续出现） |
| `RecordGenerator: error meet cause ..., recover time [n]` | DTS 连接出错，10 秒后重连（最多 150 次，超过后退出） |
| `RecordGenerator:reconnect, checkpoint ...` | 已重连，从最后处理的记录继续 |
| `save point <位点>` | 停止、空闲、重连或出错退出前写入的位点（每 50 条的定期写入不打印） |
| `Cluster changed from ... to ...` | DTS 发生主备切换，自动重连 |
| `EtlRecordProcessor: process record failed ...` | 遇到无法处理的数据，程序退出 |

---

## 8. 运行管理

| 操作 | 命令 |
| --- | --- |
| 启动并设置开机自启 | `systemctl enable --now dts-consumer@<实例>` |
| 停止 | `systemctl stop dts-consumer@<实例>`（发送 SIGINT，正常退出） |
| 重启（例如修改配置后） | `systemctl restart dts-consumer@<实例>` |
| 查看状态 | `systemctl status dts-consumer@<实例>` |
| 查看当前位点 | `redis-cli -h <redis_host> GET <save_point_key>` |
| 查看队列积压（队列模式） | `redis-cli -h <redis_host> LLEN <send_queue>` |

退出码：`0` 表示收到 SIGINT 正常退出；`255` 表示出错退出，需要外部重启（systemd 服务已配置 `Restart=always`）。
不使用 systemd 时，请用 supervisor 等工具实现相同的自动重启。

服务默认以 root 运行。如需使用普通用户，在 `/etc/systemd/system/dts-consumer@.service.d/override.conf` 中设置 `User=`，并确保该用户能写 `log_path`。

资源占用（本地测试）：内存约 25–30 MB，空闲时 CPU 接近 0。

---

## 9. 从 Java 版迁移

配置文件和 Redis 位点格式都相同，可以直接接着 Java 版的进度继续消费：

1. 停止 Java 版进程。
2. 把原配置文件复制为 `/etc/dts-consumer/<实例>.config`，内容不用修改（保持相同的 `save_point_key`）。
3. `systemctl enable --now dts-consumer@<实例>`。程序会从 Java 版最后保存的位点继续，下游会收到少量重复数据（见 6.3）。

**不要让 Java 版和 Rust 版同时使用相同的 `save_point_key` 或 `send_queue`。**
如果想先并行试运行对比，请给 Rust 版使用不同的 `save_point_key`、`send_queue`（或 `send_url`）和 `log_path`。如果 DTS 限制同一消费组的连接数，可以为试运行新建一个消费组。

---

## 10. 常见问题

**启动后马上退出**：查看日志或 `journalctl` 中的 `DTSConsumer: failed cause …`，常见原因是配置项缺失、Redis 连不上（注意固定为 6379 端口）或 Redis 密码错误。

**连接 DTS 失败、不断出现 `error meet cause`**：检查 `broker_url`、账号密码、`sid_name`，以及服务器到 DTS 地址的网络（VPC 地址需要在同一 VPC 内）。
若日志是 `Disconnected: connection closed by peer ... (after N ms in state UP)`，说明网络和账号都没问题（已通过认证），而是 DTS 不接受客户端的协议版本：
请确认使用的是 1.5.2 及以上版本（内置针对 DTS 的 librdkafka 补丁）。

**表有变更但没有推送**：检查 `focus_tables` 是否与表名完全一致（区分大小写、不能有多余空格），以及是否配置了 `focus_bus_ids`。

**HTTP 模式不断重启**：查看日志中的 `推送表` / `发送数据` / 响应内容，修复接口，或让接口对这条数据返回 `{"errorcode":0}`。

**队列模式下 Redis 内存上涨**：下游消费跟不上，用 `LLEN` 查看积压。
