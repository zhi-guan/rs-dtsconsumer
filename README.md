# rs-dtsconsumer

[qn-dtsconsumer](https://github.com/zhi-guan/qn-dtsconsumer)（Java）的 Rust 重写版：消费阿里云 DTS（Kafka 协议 + Avro）里的 MySQL 变更，
按 `focus_tables` / `focus_bus_ids` 过滤后推送到 Redis 队列（`send_queue`）或 HTTP 接口（`send_url`），并把消费位点写入 Redis。

**配置文件、推送数据格式、Redis 位点格式、日志格式都和 Java 版保持一致**，可直接替换。

## 使用

**完整使用文档：[docs/USAGE.md](docs/USAGE.md)**（安装、配置项、Redis 队列 / HTTP 两种推送模式、数据格式、位点与重启、日志、从 Java 版迁移）。

```shell
sudo apt install ./dts-consumer_<版本>_debian13_amd64.deb     # 从 GitHub Releases 下载
sudo cp /etc/dts-consumer/example.config.sample /etc/dts-consumer/member.config
sudo systemctl enable --now dts-consumer@member
```

或直接运行：`dts-consumer xxx.config`。配置文件与 Java 版完全相同，见 [conf/example.config](conf/example.config)。

## 构建与发布

* **发布**：推送 `v<Cargo.toml 中的版本号>` 标签后，GitHub Actions（`.github/workflows/release.yml`）在 `debian:trixie` 容器中测试、构建，
  并发布 Debian 13 amd64 的 `.deb`、`tar.gz` 和 `SHA256SUMS` 到 GitHub Releases。
* **本地构建**：`cargo build --release`（需要 Rust 1.80+、C 编译器、make、cmake，用于编译内置的 librdkafka）；
  `cargo deb` 生成 deb 包。release 产物约 4.5 MB，无其他运行时依赖。

## 和 Java 版的一致性

### 推送内容（逐字节一致）

Java 版用 fastjson 的 `JSONObject`（底层 `HashMap`）拼 JSON，输出的 key 顺序是 HashMap 的迭代顺序。本项目在 `src/fastjson.rs`
中模拟了 Java `String.hashCode`、HashMap 桶分布与扩容，以及 fastjson 的转义规则和"值为 null 不输出"的行为，因此推送数据和 Java 版**逐字节相同**，
例如 README 中原有的样例：

```text
{"optType":"UPDATE","record_ID":214401038,"fields":"{\"terminal_type\":{\"BF\":\"1\",\"AF\":\"1\"},...}","recordTimestamp":1748241090,"table":"rb_user_setting"}
```

字段值转换（`MysqlFieldConverter` / `FieldValue.toString`）逐一移植，其中依赖 JDK 内部实现的两处也做到了与 JDK 完全一致：

* **`Double.toString`**（FLOAT/DOUBLE 列）：移植了 JDK 8–18 的 `FloatingDecimal` 算法（`src/jdouble.rs`）。该算法并不总是输出最短表示
  （如 `1.0E23` 输出为 `9.999999999999999E22`、FLOAT 值 `-174.13528442382812`），通用格式化库约 1% 的值会与 Java 不同。
* **字符集解码**（CHAR/VARCHAR 列）：UTF-8/UTF-16/UTF-32/ASCII/ISO-8859-1 按 JDK 解码器的规则实现（包括非法字节被替换成几个 `�`）；
  其余字符集（GBK、GB2312、GB18030、Big5、Shift_JIS、EUC-KR、EUC-JP、各 Windows/ISO/IBM 代码页…）使用**从 JDK 导出的解码表**
  `src/charsets.bin`（由 `xcheck/GenCharsets.java` 生成）。MySQL 字符集名的解析也与 Java 相同，例如 `latin1` 在 Java 中是 ISO-8859-1
  （不是 windows-1252），`cp932` 在 Java 中解析为 `x-IBM942C`。

### 验证

`xcheck/` 下是与**原 jar** 的对照测试，需要 JDK（8–18）和原 jar：

```shell
# 1) 差分测试：随机生成的 DTS 记录 + 穷举的字符集/浮点数
JAVA_JAR=/path/to/DTS_Consumer-1.5-SNAPSHOT-jar-with-dependencies.jar xcheck/run.sh 30000
# 2) 端到端：真实 Kafka(SASL/PLAIN) + Redis，原 jar 与 Rust 版各消费一遍同一个 topic
cargo run --release --example produce_fixtures -- 127.0.0.1:19092 dts_topic 5
JAVA_JAR=... EXPECTED=<推送条数> MODE=queue xcheck/e2e.sh   # 或 MODE=http
```

推送内容与 Java 版逐条比较；位点方面，Java 版停在 50 的整数倍处，Rust 版停在最后一条记录（见"已知差异"）。

1. **差分测试**（`run.sh`）：把同一批输入分别交给 Rust 实现和原 jar 中的代码（`AvroDeserializer` → `MysqlRecordPrinter` → `DTSConsumer` 的过滤逻辑，
   以及 `FieldValue.toString`、`Double.toString`），逐行比较输出。最近一次结果（OpenJDK 11）：
   * 60,000 条记录结果全部一致（覆盖所有列类型、各种字符集、控制字符/emoji、HashMap 哈希冲突与扩容、DDL/空镜像/非法类型等会让 Java 退出的异常输入）
   * 2,089,392 次字符集解码全部一致（37 个 MySQL 字符集名及别名 × 全部 1/2 字节输入 + 随机含非法字节的字符串）
   * 1,000,000 个 `Double.toString` 全部一致
2. **端到端**（`e2e.sh`）：本地 Kafka 3.9（SASL_PLAINTEXT/PLAIN，与 DTS 相同的 `用户名-sid` 登录方式）中写入 114,410 条 DTS 记录 + 心跳消息，
   原 jar 与 Rust 版分别消费，比较推送出的全部数据和 Redis 位点：

   | 模式 | 指标 | Java（原 jar，OpenJDK 11 默认参数） | Rust |
   | --- | --- | --- | --- |
   | Redis 队列 | 推送数据 | 93,585 条 | **完全一致** |
   | | 峰值内存 RSS | 201.5 MB | **27.7 MB** |
   | | 处理全部记录耗用 CPU | 10.1 s | **2.1 s** |
   | | 吞吐 | 10,360 条/s | 10,939 条/s（两者都受限于逐条同步 RPUSH） |
   | HTTP | 推送数据 / Content-Type | 93,585 条 | **完全一致** |
   | | 峰值内存 RSS | 235.8 MB | **27.6 MB** |
   | | 耗用 CPU | 29.9 s | **4.1 s** |
   | 空闲时 | CPU 占用 | 0.8%–1.1% | **≈0%** |

   注：HTTP 模式的接收端是本地 Python 测试服务，吞吐数字（Java 489 条/s，Rust 4,426 条/s）不代表线上接口的表现。

### 运行行为

| 行为 | 说明 |
| --- | --- |
| 起始位点 | 先读 Redis `save_point_key`，为空则用 `initial_checkpoint_name`；按时间戳 seek（`offsetsForTimes`） |
| 位点保存 | 每处理 50 条记录（含不关心的表）`SET save_point_key "<sourceTimestamp>@<recordID>@<topic>-0"`；另外在正常停止、空闲 5s、重连前、出错退出前写入最后处理的记录（见"已知差异"） |
| 过滤 | 跳过 ≤48 字节的心跳消息；DDL 不推送；`focus_tables`、`focus_bus_ids` 规则同 Java（包括 `String.split` 的细节） |
| 配置文件 | 按 `java.util.Properties` 规则解析，**以 ISO-8859-1 读取**（与 Java 相同：配置里写中文表名不会匹配） |
| 推送失败 | Redis/HTTP 任一失败、HTTP 非 200、返回体 `errorcode != 0` 等，记录日志后 `exit(-1)`，交给守护进程重启 |
| 数据异常 | 原 Java 会抛异常的输入（未知列类型、不支持的字符集、类型不匹配……），同样记录日志后 `exit(-1)` |
| Kafka 异常 | 最多重试 150 次，每次间隔 10s（同 Java 版）；重连后从**最后处理的记录**的时间戳 seek（Java 版回到启动位点） |
| `redis_port` | 与 Java 版相同：不生效，固定 6379 |
| 日志 | 与 log4j 配置相同的格式；`log_path` 按天滚动为 `<log_path>_yyyy-MM-dd.log` |
| 退出 | SIGINT 正常退出（exit 0） |

### 已知差异

* **减少重复推送（有意的改进）**：Java 版重连时回到**启动时的位点**（运行多久就重推多久的数据），位点也只在每 50 条时保存。
  Rust 版重连时从最后处理的记录继续，并在正常停止、空闲 5s、重连前、出错退出前额外保存位点，重启/重连后只重复位点那一秒内的记录。
  出错退出时保存的是失败那条**之前**的位置，失败的记录重启后会重新推送，不会丢数据。位点格式不变，可以随时切回 Java 版。
  `xcheck/reliability.sh` 在真实 Kafka + Redis 上验证这些行为。
* **BLOB / GEOMETRY 列**：Java 版输出的是 `recordprocessor.FieldValue@<identityHashCode>`（对象哈希，本身就是随机值）。Rust 版输出同样格式的随机十六进制值。
* **线程模型**：Java 版是"拉取线程 + 512 长度队列 + 处理线程"，处理卡住超过 10s 会主动退出。Rust 版为单线程处理（librdkafka 在后台预取），没有这个 10s 看门狗；
  HTTP（10s）和 Redis（2s）超时与 Java 客户端默认值相同，失败仍然退出。
* **重试耗尽**：Java 版重试 150 次后只是停止拉取、进程挂起；Rust 版直接 `exit(-1)`。
* **集群切换检测**：Java 版由 Kafka 客户端在元数据更新时回调；Rust 版每 30s 检查一次 cluster id，变化后同样重连。
* **UTF-32 列中的代理区码点**：Java 会得到孤立代理字符，Rust 字符串无法表示，替换为 `�`（MySQL 不允许存这样的数据）。
* **Kafka 客户端日志**：来自 librdkafka，内容与 Java Kafka 客户端不同。
* **librdkafka 补丁**：阿里云 DTS 在 ApiVersion 中虚报支持 Metadata v0–v63，实际收到新版本请求（librdkafka 2.16 发 v13）会直接断开，
  表现为 `Disconnected ... in state UP` 后 `AllBrokersDown`。`vendor/rdkafka-sys` 是把 Metadata 版本上限改为 v5（Kafka 1.0）的 librdkafka，
  详见 `vendor/README.md`。`cargo run --release --example probe -- <配置文件>` 可打印 librdkafka 全部调试日志并测试一次按时间戳定位。
* **JDK 版本**：解码表和差分测试基于 OpenJDK 11。若线上是 JDK 8，可用 JDK 8 重新运行 `xcheck/GenCharsets.java` 和 `xcheck/run.sh` 确认（两者的
  `Double.toString` 算法相同）。
* **新增**：配置中 `kafka.` 开头的项会原样传给 librdkafka，用于兼容性调优（Java 版虽有此逻辑但实际未生效）。
* **新增**：`log_level` 配置日志级别（默认 `info`，与 Java 版相同）；`debug` 记录每条取出的记录和每次推送的请求、返回，见 `docs/USAGE.md` 第 7 节。

## 代码结构

| 文件 | 对应 Java |
| --- | --- |
| `src/main.rs` | `DTSConsumer`、`Boot`、`RecordGenerator`、`ConsumerWrap` |
| `src/record.rs` | `MysqlRecordPrinter`、`DTSConsumer.buildRecordListener` 的过滤逻辑、`Util.uncompressionObjectName` |
| `src/convert.rs` | `MysqlFieldConverter`、`FieldValue` |
| `src/charset.rs` | `new String(bytes, charset)`、`JDKEncodingMapper`（数据来自 `src/charsets.bin`） |
| `src/jdouble.rs` | `Double.toString`（JDK 8–18 `FloatingDecimal`） |
| `src/avro.rs` | `com.alibaba.dts.formats.avro.*`（按 `schema/Record.avsc` 手写的零拷贝解码器） |
| `src/fastjson.rs` | fastjson `JSONObject.toJSONString()` + `java.util.HashMap` 顺序 |
| `src/config.rs` | `java.util.Properties.load` |
| `src/sink.rs` | Jedis、OkHttp、`send_data` / `send_data_queue` |
| `src/logger.rs` | `log4j.properties` |
