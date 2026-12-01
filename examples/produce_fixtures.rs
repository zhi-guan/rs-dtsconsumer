//! Test helper for the end-to-end comparison (see xcheck/e2e.sh): writes the xcheck Avro
//! fixtures that do not make the consumer exit into a Kafka topic, interleaved with
//! DTS-style <=48-byte heartbeat messages.
//!
//!   cargo run --release --example produce_fixtures -- <brokers> <topic> <repeat> [user] [password]
//!
//! With `DTS_TIMESTAMPS=1` each message gets its record's `sourceTimestamp` as Kafka timestamp
//! in seconds (as DTS does), so seeking by a save point lands on the right record. Use repeat=1 then
//! (timestamps must increase) and a topic with `retention.ms=-1` (the timestamps are from 2023).

use rdkafka::config::ClientConfig;
use rdkafka::producer::{BaseProducer, BaseRecord, Producer};
use std::time::Duration;

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let brokers = &args[1];
    let topic = &args[2];
    let repeat: usize = args[3].parse().unwrap();
    let user = args.get(4).map(String::as_str).unwrap_or("admin-sid");
    let password = args.get(5).map(String::as_str).unwrap_or("secret");

    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("xcheck");
    let ok: Vec<(i64, Vec<u8>)> = std::fs::read_to_string(dir.join("rust_out.txt"))
        .expect("run `cargo test xcheck_generate -- --ignored` first")
        .lines()
        .filter(|l| l.contains(" [] ") && !l.ends_with(" ERR"))
        .map(|l| {
            // xcheck::generate: sourceTimestamp = 1_700_000_000 + fixture index
            let ts = 1_700_000_000 + l[..5].parse::<i64>().unwrap();
            let avro = std::fs::read(dir.join("fixtures").join(format!("{}.avro", &l[..5])));
            (ts, avro.unwrap())
        })
        .collect();

    let producer: BaseProducer = ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .set("security.protocol", "sasl_plaintext")
        .set("sasl.mechanisms", "PLAIN")
        .set("sasl.username", user)
        .set("sasl.password", password)
        .set("linger.ms", "20")
        .set("queue.buffering.max.messages", "1000000")
        .create()
        .expect("producer");
    let with_ts = std::env::var("DTS_TIMESTAMPS").is_ok_and(|v| v == "1");
    let heartbeat = [0u8; 48];
    let mut sent = 0usize;
    for _ in 0..repeat {
        for (i, (ts, payload)) in ok.iter().enumerate() {
            let ts = with_ts.then_some(*ts); // DTS uses seconds, not ms
            if i % 100 == 0 {
                send(&producer, topic, &heartbeat, ts);
            }
            send(&producer, topic, payload, ts);
            sent += 1;
        }
    }
    producer.flush(Duration::from_secs(60)).expect("flush");
    println!("{sent}");
}

fn send(p: &BaseProducer, topic: &str, payload: &[u8], ts_ms: Option<i64>) {
    loop {
        let mut r = BaseRecord::<(), [u8]>::to(topic)
            .partition(0)
            .payload(payload);
        if let Some(ts) = ts_ms {
            r = r.timestamp(ts);
        }
        match p.send(r) {
            Ok(()) => return,
            Err((_, _)) => {
                p.poll(Duration::from_millis(50));
            }
        }
    }
}
