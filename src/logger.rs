//! Minimal logger reproducing the Java project's log4j.properties:
//!
//! * stdout:  `[%d] %p %m (%c)%n` – INFO and above, DEBUG for the app itself
//! * file:    `%-d{yyyy-MM-dd HH:mm:ss}  [ %t:%r ] - [ %p ]  %m%n` – INFO and above,
//!   DailyRollingFileAppender with DatePattern `'_'yyyy-MM-dd'.log'`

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

impl Logger {
    fn enabled_stdout(&self, m: &Metadata) -> bool {
        m.level() <= Level::Info || (m.level() == Level::Debug && m.target() == APP_TARGET)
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
        if r.level() > Level::Info {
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

pub fn init(path: &str) {
    let path = PathBuf::from(path);
    let now = Local::now();
    // log4j uses the existing file's mtime to name the first rolled file.
    let scheduled = std::fs::metadata(&path)
        .and_then(|m| m.modified())
        .map(|t| DateTime::<Local>::from(t).date_naive())
        .unwrap_or(now.date_naive());
    let logger = Logger {
        path: path.clone(),
        start: Instant::now(),
        state: Mutex::new(FileState {
            file: open(&path),
            scheduled,
            next_check: next_midnight(now),
        }),
    };
    log::set_boxed_logger(Box::new(logger)).expect("logger already set");
    log::set_max_level(LevelFilter::Debug);
}
