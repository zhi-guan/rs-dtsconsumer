//! Minimal logger reproducing the Java project's log4j.properties:
//!
//! * stdout:  `[%d] %p %m (%c)%n` – INFO and above, DEBUG for the app itself
//! * file:    `%-d{yyyy-MM-dd HH:mm:ss}  [ %t:%r ] - [ %p ]  %m%n` – INFO and above,
//!   DailyRollingFileAppender with DatePattern `'_'yyyy-MM-dd'.log'`
//!
//! `log_level` (Rust-only config key) changes the threshold for both outputs. The default,
//! `info`, is exactly the Java behaviour above. `debug` adds the consumer's own debug lines
//! (records read from Kafka, push requests / responses) and librdkafka's debug output;
//! `trace` lets everything through, including the HTTP / Redis client libraries.

use chrono::{DateTime, Duration, Local, NaiveDate, TimeZone};
use log::{Level, LevelFilter, Log, Metadata, Record};
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::PathBuf;
use std::sync::Mutex;
use std::time::Instant;

pub const APP_TARGET: &str = "dts_consumer::DTSConsumer";

struct FileState {
    file: Option<File>,
    /// date whose name the current file will be rolled to
    scheduled: NaiveDate,
    next_check: DateTime<Local>,
}

struct Logger {
    level: LevelFilter,
    path: PathBuf,
    start: Instant,
    state: Mutex<FileState>,
}

fn next_midnight(now: DateTime<Local>) -> DateTime<Local> {
    let tomorrow = now.date_naive() + Duration::days(1);
    Local
        .from_local_datetime(&tomorrow.and_hms_opt(0, 0, 0).unwrap())
        .earliest()
        .unwrap_or(now + Duration::days(1))
}

fn open(path: &PathBuf) -> Option<File> {
    if let Some(dir) = path.parent() {
        let _ = std::fs::create_dir_all(dir);
    }
    match OpenOptions::new().create(true).append(true).open(path) {
        Ok(f) => Some(f),
        Err(e) => {
            eprintln!(
                "log4j:ERROR could not open log file {}: {e}",
                path.display()
            );
            None
        }
    }
}

/// Parses the `log_level` config value (case-insensitive); `None` when unset.
pub fn parse_level(v: Option<&str>) -> Result<LevelFilter, String> {
    match v.map(|s| s.trim().to_ascii_lowercase()).as_deref() {
        None | Some("") | Some("info") => Ok(LevelFilter::Info),
        Some("error") => Ok(LevelFilter::Error),
        Some("warn") => Ok(LevelFilter::Warn),
        Some("debug") => Ok(LevelFilter::Debug),
        Some("trace") => Ok(LevelFilter::Trace),
        Some(other) => Err(format!(
            "invalid log_level `{other}` (expected error, warn, info, debug or trace)"
        )),
    }
}

/// Targets whose DEBUG output is shown at `log_level=debug`; other crates only at `trace`.
fn own_target(target: &str) -> bool {
    ["dts_consumer", "librdkafka", "rdkafka"]
        .iter()
        .any(|p| target.starts_with(p))
}

impl Logger {
    fn enabled_file(&self, m: &Metadata) -> bool {
        match self.level {
            LevelFilter::Trace => true,
            LevelFilter::Debug => {
                m.level() <= Level::Info || (m.level() == Level::Debug && own_target(m.target()))
            }
            l => m.level() <= l,
        }
    }

    fn enabled_stdout(&self, m: &Metadata) -> bool {
        // default (info): the Java log4j setup also shows the app's own DEBUG lines on stdout
        self.enabled_file(m)
            || (self.level == LevelFilter::Info
                && m.level() == Level::Debug
                && m.target() == APP_TARGET)
    }
}

impl Log for Logger {
    fn enabled(&self, m: &Metadata) -> bool {
        self.enabled_stdout(m)
    }

    fn log(&self, r: &Record) {
        if !self.enabled(r.metadata()) {
            return;
        }
        let now = Local::now();
        let level = match r.level() {
            Level::Error => "ERROR",
            Level::Warn => "WARN",
            Level::Info => "INFO",
            Level::Debug => "DEBUG",
            Level::Trace => "TRACE",
        };
        {
            let mut out = std::io::stdout().lock();
            let _ = writeln!(
                out,
                "[{}] {} {} ({})",
                now.format("%Y-%m-%d %H:%M:%S,%3f"),
                level,
                r.args(),
                r.target()
            );
        }
        if !self.enabled_file(r.metadata()) {
            return;
        }
        let thread = std::thread::current();
        let line = format!(
            "{}  [ {}:{} ] - [ {} ]  {}\n",
            now.format("%Y-%m-%d %H:%M:%S"),
            thread.name().unwrap_or("rdkafka"),
            self.start.elapsed().as_millis(),
            level,
            r.args()
        );
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if now >= st.next_check {
            st.next_check = next_midnight(now);
            let rolled = format!(
                "{}_{}.log",
                self.path.display(),
                st.scheduled.format("%Y-%m-%d")
            );
            st.file = None;
            let _ = std::fs::rename(&self.path, rolled);
            st.file = open(&self.path);
            st.scheduled = now.date_naive();
        }
        if let Some(f) = st.file.as_mut() {
            let _ = f.write_all(line.as_bytes());
        }
    }

    fn flush(&self) {
        let _ = std::io::stdout().flush();
    }
}

pub fn init(path: &str, level: LevelFilter) {
    let path = PathBuf::from(path);
    let now = Local::now();
    // log4j uses the existing file's mtime to name the first rolled file.
    let scheduled = std::fs::metadata(&path)
        .and_then(|m| m.modified())
        .map(|t| DateTime::<Local>::from(t).date_naive())
        .unwrap_or(now.date_naive());
    let logger = Logger {
        level,
        path: path.clone(),
        start: Instant::now(),
        state: Mutex::new(FileState {
            file: open(&path),
            scheduled,
            next_check: next_midnight(now),
        }),
    };
    log::set_boxed_logger(Box::new(logger)).expect("logger already set");
    log::set_max_level(level.max(LevelFilter::Debug));
}

#[cfg(test)]
mod tests {
    use super::*;
    use log::MetadataBuilder;

    fn logger(level: LevelFilter) -> Logger {
        let now = Local::now();
        Logger {
            level,
            path: PathBuf::new(),
            start: Instant::now(),
            state: Mutex::new(FileState {
                file: None,
                scheduled: now.date_naive(),
                next_check: now,
            }),
        }
    }

    /// (stdout, file) visibility of one record
    fn shown(l: &Logger, level: Level, target: &str) -> (bool, bool) {
        let m = MetadataBuilder::new().level(level).target(target).build();
        (l.enabled_stdout(&m), l.enabled_file(&m))
    }

    #[test]
    fn levels() {
        const REC: &str = "dts_consumer::RecordGenerator";
        let info = logger(parse_level(None).unwrap());
        // default = Java log4j setup
        assert_eq!(shown(&info, Level::Info, REC), (true, true));
        assert_eq!(shown(&info, Level::Debug, APP_TARGET), (true, false));
        assert_eq!(shown(&info, Level::Debug, REC), (false, false));

        let debug = logger(parse_level(Some(" DEBUG ")).unwrap());
        assert_eq!(shown(&debug, Level::Debug, REC), (true, true));
        assert_eq!(shown(&debug, Level::Debug, "librdkafka"), (true, true));
        assert_eq!(shown(&debug, Level::Debug, "ureq::unit"), (false, false));
        assert_eq!(shown(&debug, Level::Trace, REC), (false, false));

        let trace = logger(parse_level(Some("trace")).unwrap());
        assert_eq!(shown(&trace, Level::Trace, "ureq::unit"), (true, true));

        let warn = logger(parse_level(Some("warn")).unwrap());
        assert_eq!(shown(&warn, Level::Info, REC), (false, false));
        assert_eq!(shown(&warn, Level::Debug, APP_TARGET), (false, false));
        assert_eq!(shown(&warn, Level::Warn, REC), (true, true));

        assert!(parse_level(Some("verbose")).is_err());
    }
}
