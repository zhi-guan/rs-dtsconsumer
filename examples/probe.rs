//! Diagnostic: connect to a DTS broker with full librdkafka debug output and run one
//! offsets_for_times. Usage: cargo run --release --example probe -- <config> [key=value ...]
//! Extra key=value pairs are passed to librdkafka (e.g. debug=all).
use rdkafka::client::ClientContext;
use rdkafka::config::{ClientConfig, RDKafkaLogLevel};
use rdkafka::consumer::{BaseConsumer, Consumer, ConsumerContext};
use rdkafka::{Offset, TopicPartitionList};
use std::time::Duration;

struct Ctx;
impl ClientContext for Ctx {
    fn log(&self, _level: RDKafkaLogLevel, fac: &str, msg: &str) {
        eprintln!("{} {fac} {msg}", chrono::Local::now().format("%H:%M:%S%.3f"));
    }
}
impl ConsumerContext for Ctx {}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let text = std::fs::read_to_string(&args[1]).unwrap();
    let get = |k: &str| {
        text.lines()
            .find_map(|l| l.strip_prefix(&format!("{k}=")))
            .unwrap_or_default()
            .trim()
            .to_owned()
    };
    let topic = get("topic");
    let ts: i64 = get("initial_checkpoint_name").parse().unwrap();
    let mut cfg = ClientConfig::new();
    cfg.set("bootstrap.servers", get("broker_url"))
        .set("group.id", get("group_name"))
        .set("enable.auto.commit", "false")
        .set("security.protocol", "sasl_plaintext")
        .set("sasl.mechanisms", "PLAIN")
        .set("sasl.username", format!("{}-{}", get("username"), get("sid_name")))
        .set("sasl.password", get("password"))
        .set("debug", "broker,protocol,security,metadata")
        .set_log_level(RDKafkaLogLevel::Debug);
    for kv in &args[2..] {
        let (k, v) = kv.split_once('=').unwrap();
        cfg.set(k, v);
    }
    let c: BaseConsumer<Ctx> = cfg.create_with_context(Ctx).unwrap();
    let mut tpl = TopicPartitionList::new();
    tpl.add_partition_offset(&topic, 0, Offset::Offset(ts)).unwrap();
    let r = c.offsets_for_times(tpl, Duration::from_secs(15));
    eprintln!("RESULT: {r:?}");
}
