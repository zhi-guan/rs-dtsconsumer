//! Rust port of qn-dtsconsumer (`cn.rocketbird.dts.kakfa.DTSConsumer`).
//!
//! Consumes Aliyun DTS (Kafka protocol, Avro payload), converts MySQL row changes to the
//! same JSON the Java version produced and pushes them to a Redis list (`send_queue`) or
//! an HTTP endpoint (`send_url`). Every 50 records a save point is written to Redis; it is
//! also written on shutdown, after 5s idle, before a reconnect and before an error exit
//! (same format), and a reconnect resumes from the last processed record.

mod avro;
mod charset;
mod config;
mod convert;
mod fastjson;
mod jdouble;
mod logger;
mod record;
mod sink;
#[cfg(test)]
mod xcheck;

use anyhow::{anyhow, bail, Context, Result};
use log::{debug, error, info, warn};
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::message::Message;
use rdkafka::{Offset, TopicPartitionList};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use config::Props;
use record::{java_split, Filter};
use sink::{Http, HttpError, Redis};

const SAVE_POINT_EVERY: u32 = 50;
// recordgenerator.Names defaults (the Java code never overrides them)
const TRY_TIME: u32 = 150;
const TRY_BACK_TIME_MS: u64 = 10_000;
const POLL_TIMEOUT_MS: u64 = 500;
const CLUSTER_CHECK_EVERY: Duration = Duration::from_secs(30);
/// offsetsForTimes timeout (Java: one 60s call)
const SEEK_TIMEOUT: Duration = Duration::from_secs(60);

/// `common.Checkpoint`
#[derive(Debug, Clone)]
struct Checkpoint {
    topic_partition: Option<String>,
    timestamp: i64,
    offset: i64,
}

impl std::fmt::Display for Checkpoint {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "Checkpoint[ topicPartition: {} timestamp: {}, offset: {}, info: ]",
            self.topic_partition.as_deref().unwrap_or("null"),
            self.timestamp,
            self.offset
        )
    }
}

/// `Boot#parseCheckpoint`: `timestamp`, `timestamp@offset` or `timestamp@offset@topic-partition`.
fn parse_checkpoint(s: &str) -> Result<Checkpoint> {
    let nfe = |v: &str| anyhow!("java.lang.NumberFormatException: For input string: \"{v}\"");
    let long = |v: &str| v.parse::<i64>().map_err(|_| nfe(v));
    let parts = java_split(s, '@');
    match parts.len() {
        1 => Ok(Checkpoint {
            topic_partition: None,
            timestamp: long(parts[0])?,
            offset: -1,
        }),
        2 => Ok(Checkpoint {
            topic_partition: None,
            timestamp: long(parts[0])?,
            offset: long(parts[1])?,
        }),
        3 => {
            let tp = java_split(parts[2], '-');
            let p = tp
                .get(1)
                .ok_or_else(|| anyhow!("java.lang.ArrayIndexOutOfBoundsException: 1"))?;
            let partition: i32 = p.parse().map_err(|_| nfe(p))?;
            Ok(Checkpoint {
                topic_partition: Some(format!("{}-{}", tp[0], partition)),
                timestamp: long(parts[0])?,
                offset: long(parts[1])?,
            })
        }
        _ => bail!("invalid checkpoint [{s}]"),
    }
}

struct Settings {
    user: String,
    password: String,
    sid: String,
    group: String,
    topic: String,
    broker: String,
    save_point_key: String,
    send_url: Option<String>,
    send_queue: Option<String>,
    filter: Filter,
    /// extra librdkafka settings from `kafka.*` keys (Rust-only extension)
    kafka_overrides: Vec<(String, String)>,
}

fn required(p: &Props, key: &str) -> Result<String> {
    p.get(key)
        .map(str::to_owned)
        .ok_or_else(|| anyhow!("java.lang.NullPointerException: missing config `{key}`"))
}

/// The last record that was fully handled (pushed, or skipped by the filters).
#[derive(Debug, Clone, PartialEq)]
struct Progress {
    source_timestamp: i64,
    record_id: i64,
    /// `<topic>-<partition>`
    tp: String,
}

/// Same string the Java version writes: `<sourceTimestamp>@<recordID>@<topic>-<partition>`.
fn save_point_string(p: &Progress) -> String {
    format!("{}@{}@{}", p.source_timestamp, p.record_id, p.tp)
}

/// Where a reconnect starts: the last handled record (seeking by its timestamp, which stays
/// valid across a DTS cluster switch), or the startup checkpoint if nothing was handled yet.
fn resume_checkpoint(initial: &Checkpoint, last: Option<&Progress>) -> Checkpoint {
    match last {
        Some(p) => Checkpoint {
            topic_partition: Some(p.tp.clone()),
            timestamp: p.source_timestamp,
            offset: p.record_id,
        },
        None => initial.clone(),
    }
}

struct App {
    s: Settings,
    redis: Redis,
    http: Http,
    /// records handled since the last save point write
    save_point_counter: u32,
    last: Option<Progress>,
    /// test-only: force one reconnect after this many records (`DTS_CONSUMER_TEST_RECONNECT_AFTER`)
    #[cfg(feature = "test-hooks")]
    reconnect_after: Option<u64>,
}

enum SessionEnd {
    Shutdown,
    /// Kafka-side failure: Java's RecordGenerator retries it.
    Recoverable(anyhow::Error),
}

impl App {
    /// The `mysqlRecordPrinter` RecordListener.
    fn on_record(&mut self, payload: &[u8], topic: &str, partition: i32, offset: i64) -> Result<()> {
        let rec = avro::decode(payload).context("AvroDeserializer: deserialize record failed")?;
        // Java logs this at DEBUG; here it is TRACE so `log_level=debug` gets one line per record
        log::trace!(target: "dts_consumer::EtlRecordProcessor", "EtlRecordProcessor: meet [{}] record type", rec.operation_name());
        let out = record::process(&rec, &self.s.filter)?;
        // DTS sends a HEARTBEAT record every few ms: only shown at trace
        let level = match rec.operation_name() {
            "HEARTBEAT" => log::Level::Trace,
            _ => log::Level::Debug,
        };
        if log::log_enabled!(target: "dts_consumer::EtlRecordProcessor", level) {
            log::log!(target: "dts_consumer::EtlRecordProcessor", level,
                "kafka offset {offset}: record [id={}, op={}, object={}, table={}, sourceTimestamp={}] -> {}, fields {}",
                rec.id,
                rec.operation_name(),
                rec.object_name.as_deref().unwrap_or("null"),
                out.table.as_deref().unwrap_or("null"),
                rec.source_timestamp,
                out.skipped.map_or("send".into(), |r| format!("skip: {r}")),
                out.fields.as_ref().map_or("null".into(), |f| f.to_json_string()));
        }
        if let Some((table, data)) = out.send {
            match self.s.send_queue.as_deref().filter(|q| !q.is_empty()) {
                Some(queue) => {
                    debug!(target: "dts_consumer::Sink", "RPUSH {queue} 推送表:{table} 数据:{data}");
                    match self.redis.rpush(queue, &data) {
                        Ok(len) => debug!(target: "dts_consumer::Sink", "RPUSH {queue} ok, list length {len}"),
                        Err(e) => {
                            error!(target: "dts_consumer::DTSConsumer", "{e:#}");
                            self.exit_failed();
                        }
                    }
                }
                None => match self.http.send(self.s.send_url.as_deref(), &data, &table) {
                    Ok(()) => {}
                    Err(HttpError::Io(e)) => {
                        error!(target: "dts_consumer::DTSConsumer", "{e:#}");
                        self.exit_failed();
                    }
                    Err(HttpError::Business(e)) => {
                        error!(target: "dts_consumer::DTSConsumer", "业务执行异常，主动退出");
                        error!(target: "dts_consumer::DTSConsumer", "{e:#}");
                        self.exit_failed();
                    }
                },
            }
        }
        // Only now is the record done: a save point never points past an unpushed record.
        let progress = Progress {
            source_timestamp: rec.source_timestamp,
            record_id: out.record_id,
            tp: format!("{topic}-{partition}"),
        };
        self.save_point_counter += 1;
        if self.save_point_counter == SAVE_POINT_EVERY {
            let sp = save_point_string(&progress);
            self.redis.set(&self.s.save_point_key, &sp)?;
            debug!(target: "dts_consumer::SavePoint", "save point {sp} (every {SAVE_POINT_EVERY} records)");
            self.save_point_counter = 0;
        }
        self.last = Some(progress);
        Ok(())
    }

    /// Writes the last handled record as save point if it has not been written yet.
    /// Best effort: a failure is only logged (the periodic save points still apply).
    fn flush_save_point(&mut self) {
        let Some(p) = self.last.as_ref().filter(|_| self.save_point_counter != 0) else {
            return;
        };
        let sp = save_point_string(p);
        match self.redis.set(&self.s.save_point_key, &sp) {
            Ok(()) => {
                info!(target: "dts_consumer::DTSConsumer", "save point {sp}");
                self.save_point_counter = 0;
            }
            Err(e) => {
                warn!(target: "dts_consumer::DTSConsumer", "save point {sp} not written: {e:#}")
            }
        }
    }

    /// `exit(-1)` like the Java version, after saving the position of the last record that
    /// was handled successfully (the failed record itself is processed again after restart).
    fn exit_failed(&mut self) -> ! {
        self.flush_save_point();
        std::process::exit(-1);
    }

    fn create_consumer(&self) -> Result<BaseConsumer> {
        let s = &self.s;
        let mut cfg = ClientConfig::new();
        cfg.set("bootstrap.servers", s.broker.trim())
            .set("group.id", &s.group)
            .set("enable.auto.commit", "false")
            .set("enable.auto.offset.store", "false")
            .set("security.protocol", "sasl_plaintext")
            .set("sasl.mechanisms", "PLAIN")
            .set("sasl.username", format!("{}-{}", s.user, s.sid))
            .set("sasl.password", &s.password)
            // keep the prefetch buffer small: comparable to the Java consumer's fetch size
            .set("queued.max.messages.kbytes", "4096")
            .set("fetch.message.max.bytes", "1048576");
        for (k, v) in &s.kafka_overrides {
            cfg.set(k, v);
        }
        Ok(cfg.create()?)
    }

    /// One `RecordGenerator` connection lifetime: create consumer, seek by timestamp, poll.
    fn session(&mut self, checkpoint: &Checkpoint, message: &str, stop: &AtomicBool) -> SessionEnd {
        let consumer = match self.create_consumer() {
            Ok(c) => Arc::new(c),
            Err(e) => return SessionEnd::Recoverable(e),
        };
        let tp_name = format!("{}-0", self.s.topic);
        info!(target: "dts_consumer::ConsumerWrap", "RecordGenerator:  assigned for {tp_name} with checkpoint {checkpoint}");
        let offset = match seek_by_timestamp(&consumer, &self.s.topic, checkpoint.timestamp, stop) {
            Ok(o) => o,
            Err(e) => return SessionEnd::Recoverable(e),
        };
        let mut tpl = TopicPartitionList::new();
        if let Err(e) = tpl.add_partition_offset(&self.s.topic, 0, Offset::Offset(offset)) {
            return SessionEnd::Recoverable(e.into());
        }
        if let Err(e) = consumer.assign(&tpl) {
            return SessionEnd::Recoverable(e.into());
        }
        info!(target: "dts_consumer::RecordGenerator", "RecordGenerator:{message}, checkpoint {checkpoint}");

        let mut cluster_id: Option<String> = None;
        let mut next_cluster_check = Instant::now();
        let mut idle_log_at = Instant::now() + Duration::from_secs(5);
        while !stop.load(Ordering::Relaxed) {
            // ClusterSwitchListener: a different cluster id requires a reconnect + reseek.
            if Instant::now() >= next_cluster_check {
                next_cluster_check = Instant::now() + CLUSTER_CHECK_EVERY;
                if let Some(id) = current_cluster_id(&consumer) {
                    match &cluster_id {
                        None => {
                            info!(target: "dts_consumer::ClusterSwitchListener", "Cluster updated to {id}");
                            cluster_id = Some(id);
                        }
                        Some(old) if *old != id => {
                            return SessionEnd::Recoverable(anyhow!(
                                "Cluster changed from {old} to {id}, consumer require restart"
                            ))
                        }
                        _ => {}
                    }
                }
            }
            if let Some(err) = consumer.client().fatal_error() {
                return SessionEnd::Recoverable(anyhow!("fatal kafka error: {err:?}"));
            }
            match consumer.poll(Duration::from_millis(POLL_TIMEOUT_MS)) {
                None => {}
                Some(Err(e)) => {
                    warn!(target: "dts_consumer::RecordGenerator", "RecordGenerator: kafka error {e}")
                }
                Some(Ok(m)) => {
                    // dStore pushes <=48-byte mock records to move offsets forward; ignore them.
                    if m.payload().is_none_or(|p| p.len() <= 48) {
                        log::trace!(target: "dts_consumer::RecordGenerator",
                            "kafka offset {}: {}-byte mock record, ignored",
                            m.offset(), m.payload().map_or(0, |p| p.len()));
                    }
                    if let Some(p) = m.payload().filter(|p| p.len() > 48) {
                        if let Err(e) = self.on_record(p, m.topic(), m.partition(), m.offset()) {
                            error!(target: "dts_consumer::EtlRecordProcessor",
                                "EtlRecordProcessor: process record failed, raw consumer record [topic={}, partition={}, offset={}], cause {e:#}",
                                m.topic(), m.partition(), m.offset());
                            self.exit_failed();
                        }
                        idle_log_at = Instant::now() + Duration::from_secs(5);
                        #[cfg(feature = "test-hooks")]
                        if let Some(n) = self.reconnect_after.as_mut() {
                            *n -= 1;
                            if *n == 0 {
                                self.reconnect_after = None;
                                return SessionEnd::Recoverable(anyhow!(
                                    "test hook: forced reconnect"
                                ));
                            }
                        }
                        continue;
                    }
                }
            }
            if Instant::now() >= idle_log_at {
                info!(target: "dts_consumer::EtlRecordProcessor", "EtlRecordProcessor: haven't receive records from generator for  5s");
                self.flush_save_point();
                idle_log_at += Duration::from_secs(5);
            }
        }
        SessionEnd::Shutdown
    }
}

/// `consumer.offsetsForTimes` + `seek`.
///
/// The blocking `offsets_for_times` (one `SEEK_TIMEOUT` call, as in Java; its timeout is
/// also the request timeout, so it must not be split into short calls on a slow link) runs
/// on a helper thread. Meanwhile this thread serves librdkafka's log queue, which is only
/// drained by polling, so connection problems are logged as they happen, and honours
/// Ctrl+C. On shutdown the helper is left behind; the process exits right after.
fn seek_by_timestamp(
    consumer: &Arc<BaseConsumer>,
    topic: &str,
    ts: i64,
    stop: &AtomicBool,
) -> Result<i64> {
    let mut tpl = TopicPartitionList::new();
    tpl.add_partition_offset(topic, 0, Offset::Offset(ts))?;
    let (tx, rx) = std::sync::mpsc::channel();
    let c = consumer.clone();
    std::thread::spawn(move || {
        let _ = tx.send(c.offsets_for_times(tpl, SEEK_TIMEOUT));
    });
    let res = loop {
        match rx.recv_timeout(Duration::from_millis(200)) {
            Ok(r) => break r?,
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {}
            Err(e) => bail!("offsets_for_times thread: {e}"),
        }
        if stop.load(Ordering::Relaxed) {
            bail!("seek interrupted by shutdown");
        }
        // nothing is assigned yet, so this only serves the log queue
        let _ = consumer.poll(Duration::ZERO);
    };
    let _ = consumer.poll(Duration::ZERO);
    match res.find_partition(topic, 0).map(|e| e.offset()) {
        Some(Offset::Offset(o)) if o >= 0 => Ok(o),
        _ => bail!(
            "RecordGenerator:seek timestamp for topic [{topic}-0] with timestamp [{ts}] failed"
        ),
    }
}

fn current_cluster_id(consumer: &BaseConsumer) -> Option<String> {
    use rdkafka_sys as sys;
    let rk = consumer.client().native_ptr();
    // SAFETY: rk is a live handle; the returned string is owned by us and freed below.
    unsafe {
        let p = sys::rd_kafka_clusterid(rk, 0);
        if p.is_null() {
            return None;
        }
        let id = std::ffi::CStr::from_ptr(p).to_string_lossy().into_owned();
        sys::rd_kafka_mem_free(rk, p as *mut std::ffi::c_void);
        Some(id)
    }
}

fn interruptible_sleep(d: Duration, stop: &AtomicBool) {
    let end = Instant::now() + d;
    while Instant::now() < end && !stop.load(Ordering::Relaxed) {
        std::thread::sleep(Duration::from_millis(100));
    }
}

fn run(props: Props) -> Result<()> {
    const T: &str = "dts_consumer::DTSConsumer";
    let mut redis = Redis::connect(
        &required(&props, "redis_host")?,
        props.get("redis_auth").unwrap_or(""),
    )?;

    let save_point_key = required(&props, "save_point_key")?;
    let settings = Settings {
        user: required(&props, "username")?,
        password: required(&props, "password")?,
        sid: required(&props, "sid_name")?,
        group: required(&props, "group_name")?,
        topic: required(&props, "topic")?,
        broker: required(&props, "broker_url")?,
        send_url: props.get("send_url").map(str::to_owned),
        send_queue: props.get("send_queue").map(str::to_owned),
        filter: Filter {
            focus_tables: props.get("focus_tables").map(str::to_owned),
            focus_bus_ids: props.get("focus_bus_ids").unwrap_or("").to_owned(),
        },
        kafka_overrides: props
            .iter()
            .filter_map(|(k, v)| k.strip_prefix("kafka.").map(|k| (k.to_owned(), v.clone())))
            .collect(),
        save_point_key,
    };
    let checkpoint_str = match redis
        .get(&settings.save_point_key)?
        .filter(|s| !s.is_empty())
    {
        Some(c) => c,
        None => required(&props, "initial_checkpoint_name")?,
    };
    info!(target: T, "启动checkponit:{checkpoint_str}");
    debug!(
        target: T,
        "推送队列【优先】:{}； 推送地址:{}",
        settings.send_queue.as_deref().unwrap_or("null"),
        settings.send_url.as_deref().unwrap_or("null")
    );

    let checkpoint = parse_checkpoint(&checkpoint_str)?;
    info!(target: "dts_consumer::RecordGenerator", "RecordGenerator: try time [{TRY_TIME}], try backTimeMS [{TRY_BACK_TIME_MS}]");
    info!(target: "dts_consumer::Boot", "Boot: register record listener mysqlRecordPrinter");

    let stop = Arc::new(AtomicBool::new(false));
    {
        let stop = stop.clone();
        ctrlc::set_handler(move || stop.store(true, Ordering::Relaxed))?;
    }

    let mut app = App {
        s: settings,
        redis,
        http: Http::new(),
        save_point_counter: 0,
        last: None,
        #[cfg(feature = "test-hooks")]
        reconnect_after: std::env::var("DTS_CONSUMER_TEST_RECONNECT_AFTER")
            .ok()
            .and_then(|v| v.parse().ok())
            .filter(|&n: &u64| n > 0),
    };
    let mut have_try_time = 0u32;
    let mut message = "first start";
    loop {
        // Java re-seeks to the startup checkpoint here, re-pushing everything consumed since
        // the process started; resume from the last handled record instead.
        let checkpoint = resume_checkpoint(&checkpoint, app.last.as_ref());
        match app.session(&checkpoint, message, &stop) {
            SessionEnd::Shutdown => break,
            SessionEnd::Recoverable(e) => {
                app.flush_save_point();
                if stop.load(Ordering::Relaxed) {
                    break;
                }
                let can_retry = have_try_time < TRY_TIME;
                have_try_time += 1;
                if can_retry {
                    warn!(target: "dts_consumer::RecordGenerator", "RecordGenerator: error meet cause {e:#}, recover time [{have_try_time}]");
                    interruptible_sleep(Duration::from_millis(TRY_BACK_TIME_MS), &stop);
                    if stop.load(Ordering::Relaxed) {
                        break;
                    }
                    message = "reconnect";
                } else {
                    error!(target: "dts_consumer::RecordGenerator", "RecordGenerator: unrecoverable error  {e:#}, have try time [{have_try_time}]");
                    app.exit_failed();
                }
            }
        }
    }
    app.flush_save_point();
    info!(target: "dts_consumer::Boot", "StreamBoot: shutting down...");
    Ok(())
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args.len() < 2 {
        println!("缺少配置文件");
        std::process::exit(-1);
    }
    let props = match std::fs::read(&args[1])
        .with_context(|| format!("{} (No such file or directory)", args[1]))
        .and_then(|b| Props::load(&b))
    {
        Ok(p) => p,
        Err(e) => {
            eprintln!("DTSConsumer: failed cause {e:#}");
            std::process::exit(-1);
        }
    };
    let Some(log_path) = props.get("log_path") else {
        eprintln!("DTSConsumer: failed cause log_path is not configured");
        std::process::exit(-1);
    };
    let level = match logger::parse_level(props.get("log_level")) {
        Ok(l) => l,
        Err(e) => {
            eprintln!("DTSConsumer: failed cause {e}");
            std::process::exit(-1);
        }
    };
    logger::init(log_path, level);
    if let Err(e) = run(props) {
        error!(target: "dts_consumer::DTSConsumer", "DTSConsumer: failed cause {e:#}");
        std::process::exit(-1);
    }
    std::process::exit(0);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn checkpoints() {
        let c = parse_checkpoint("1623817800").unwrap();
        assert_eq!((c.timestamp, c.offset), (1623817800, -1));
        let c = parse_checkpoint("1748241090@214401038@cn_shenzhen_topic-0").unwrap();
        assert_eq!((c.timestamp, c.offset), (1748241090, 214401038));
        assert_eq!(
            c.to_string(),
            "Checkpoint[ topicPartition: cn_shenzhen_topic-0 timestamp: 1748241090, offset: 214401038, info: ]"
        );
        assert!(parse_checkpoint("abc").is_err());
        assert!(parse_checkpoint("1@2@topic").is_err());
    }

    #[test]
    fn save_points_and_resume() {
        let p = Progress {
            source_timestamp: 1748241090,
            record_id: 214401038,
            tp: "cn_shenzhen_topic-0".into(),
        };
        let sp = save_point_string(&p);
        assert_eq!(sp, "1748241090@214401038@cn_shenzhen_topic-0");
        let c = parse_checkpoint(&sp).unwrap();
        assert_eq!(c.topic_partition.as_deref(), Some("cn_shenzhen_topic-0"));

        let initial = parse_checkpoint("1623817800").unwrap();
        let r = resume_checkpoint(&initial, None);
        assert_eq!(
            (r.timestamp, r.offset, r.topic_partition),
            (1623817800, -1, None)
        );
        let r = resume_checkpoint(&initial, Some(&p));
        assert_eq!(r.to_string(), c.to_string());
    }
}
