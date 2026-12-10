//! Redis (Jedis-equivalent) and HTTP (OkHttp-equivalent) I/O.

use anyhow::{anyhow, Context, Result};
use log::{debug, error};
use std::time::{Duration, Instant};

const T: &str = "dts_consumer::DTSConsumer";
/// debug lines (not `T`: DEBUG of `T` is shown on stdout even at the default level)
const D: &str = "dts_consumer::Sink";

pub struct Redis {
    con: redis::Connection,
}

impl Redis {
    /// `new Jedis(host)` (always port 6379, 2s timeouts) + optional `auth`.
    pub fn connect(host: &str, auth: &str) -> Result<Redis> {
        let client = redis::Client::open(redis::ConnectionInfo {
            addr: redis::ConnectionAddr::Tcp(host.to_owned(), 6379),
            redis: Default::default(),
        })?;
        let timeout = Duration::from_millis(2000);
        let mut con = client
            .get_connection_with_timeout(timeout)
            .with_context(|| format!("Failed connecting to host {host}:6379"))?;
        con.set_read_timeout(Some(timeout))?;
        con.set_write_timeout(Some(timeout))?;
        if !auth.is_empty() {
            redis::cmd("AUTH").arg(auth).query::<()>(&mut con)?;
        }
        Ok(Redis { con })
    }

    pub fn get(&mut self, key: &str) -> Result<Option<String>> {
        Ok(redis::cmd("GET").arg(key).query(&mut self.con)?)
    }

    pub fn set(&mut self, key: &str, val: &str) -> Result<()> {
        redis::cmd("SET")
            .arg(key)
            .arg(val)
            .query::<()>(&mut self.con)?;
        Ok(())
    }

    /// Returns the list length after the push.
    pub fn rpush(&mut self, key: &str, val: &str) -> Result<i64> {
        Ok(redis::cmd("RPUSH")
            .arg(key)
            .arg(val)
            .query::<i64>(&mut self.con)?)
    }
}

pub struct Http {
    agent: ureq::Agent,
}

/// How a failed HTTP push should be reported (mirrors the two Java catch blocks).
pub enum HttpError {
    /// `catch (IOException e)` – transport errors and non-200 status
    Io(anyhow::Error),
    /// `catch (Exception e)` – business errors, unparsable bodies, …
    Business(anyhow::Error),
}

impl Http {
    /// OkHttp defaults: 10s connect / read / write timeouts.
    pub fn new() -> Http {
        let agent = ureq::AgentBuilder::new()
            .timeout_connect(Duration::from_secs(10))
            .timeout_read(Duration::from_secs(10))
            .timeout_write(Duration::from_secs(10))
            .build();
        Http { agent }
    }

    /// `DTSConsumer#send_data` minus the `System.exit` (done by the caller).
    pub fn send(&self, url: Option<&str>, data: &str, table: &str) -> Result<(), HttpError> {
        let url = url.ok_or_else(|| HttpError::Business(anyhow!("url == null")))?;
        let req = self
            .agent
            .post(url)
            .set("Content-Type", "application/json; charset=utf-8");
        debug!(target: D, "POST {url} 推送表:{table} 数据:{data}");
        let started = Instant::now();
        let result = req.send_string(data);
        let ms = started.elapsed().as_millis();
        let (code, body) = match result {
            Ok(r) => (
                r.status(),
                r.into_string().map_err(|e| HttpError::Io(e.into()))?,
            ),
            Err(ureq::Error::Status(code, r)) => (code, r.into_string().unwrap_or_default()),
            Err(ureq::Error::Transport(t)) => {
                debug!(target: D, "POST {url} failed after {ms}ms: {t}");
                return Err(match t.kind() {
                    ureq::ErrorKind::InvalidUrl | ureq::ErrorKind::UnknownScheme => {
                        HttpError::Business(anyhow!("{t}"))
                    }
                    _ => HttpError::Io(anyhow!("{t}")),
                })
            }
        };
        debug!(target: D, "POST {url} -> HTTP {code} in {ms}ms, 返回:{body}");
        if code != 200 {
            error!(target: T, "推送表:{table}");
            error!(target: T, "发送数据:{data}");
            error!(target: T, "非http200返回值:{code}");
            return Err(HttpError::Io(anyhow!("http状态码异常")));
        }
        check_business(&body).map_err(|e| {
            if let Some(msg) = e.downcast_ref::<Logged>() {
                error!(target: T, "推送表:{table}");
                error!(target: T, "发送数据:{data}");
                error!(target: T, "{}", msg.0);
            }
            HttpError::Business(e)
        })
    }
}

#[derive(Debug)]
struct Logged(String);
impl std::fmt::Display for Logged {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for Logged {}

/// fastjson: `(JSONObject) JSONObject.parse(body)` then `(int) json.get("errorcode") == 0`.
fn check_business(body: &str) -> Result<()> {
    let v: serde_json::Value =
        serde_json::from_str(body).context("com.alibaba.fastjson.JSONException")?;
    let obj = v
        .as_object()
        .ok_or_else(|| anyhow!("java.lang.ClassCastException: response is not a JSONObject"))?;
    match obj.get("errorcode") {
        None => {
            return Err(Logged(format!("业务返回内容异常:{body}")))
                .context(format!("业务返回内容异常{body}"))
        }
        Some(code) => {
            let n = code
                .as_i64()
                .filter(|n| {
                    i32::try_from(*n).is_ok() && !code.to_string().contains(['.', 'e', 'E'])
                })
                .ok_or_else(|| {
                    anyhow!("java.lang.ClassCastException: errorcode {code} is not an Integer")
                })?;
            if n != 0 {
                return Err(Logged(format!("业务状态码异常:{body}")))
                    .context(format!("业务状态码异常:{body}"));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn business_check() {
        assert!(check_business(r#"{"errorcode":0,"errormsg":"ok"}"#).is_ok());
        assert!(check_business(r#"{"errorcode":1}"#).is_err());
        assert!(check_business(r#"{"errorcode":"0"}"#).is_err());
        assert!(check_business(r#"{"errorcode":0.0}"#).is_err());
        assert!(check_business(r#"{"code":0}"#).is_err());
        assert!(check_business(r#"[1]"#).is_err());
        assert!(check_business("").is_err());
    }
}
