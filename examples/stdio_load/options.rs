use std::{
    env,
    ffi::{OsStr, OsString},
    path::PathBuf,
    time::Duration,
};

use super::Result;

const HELP: &str = "\
Usage: stdio_load [--requests N | --duration SEC] [options]
  --scoop PATH             Proxy executable (target/release/emanciscoop)
  --direct                 Run the echo worker without Scoop or capture
  --capture MODE           offline (default), online, or off
  --diagnostics            Request diagnostics from a debug Scoop
  --payload-bytes N        Bytes of text per message (4096)
  --in-flight N            Maximum outstanding requests (32)
  --max-frame-bytes N      Scoop inspection limit (262144)
  --requests N             Validate exactly N round trips, including warmup
  --warmup-requests N      RSS baseline after N replies (min(100000, count/10))
  --sample-every N         Replies between RSS samples (1000)
  --duration SEC           Generate traffic for SEC seconds (60)
  --warmup SEC             Duration-mode RSS warmup (10)
  --sample-interval SEC    Progress and duration-mode sample interval (2)
  --rss-csv PATH           Create a new CSV (unique file under target/)
  --max-rss-growth-mib N   Fail on confirmed growth above baseline (16)
  --stall-timeout SEC      Response and shutdown timeout (10)";

#[derive(Clone, Copy, PartialEq)]
pub enum Capture {
    Off,
    Offline,
    Online,
}

#[derive(Clone, Copy)]
pub enum Workload {
    Count {
        requests: u64,
        warmup: u64,
    },
    Timed {
        duration: Duration,
        warmup: Duration,
    },
}

pub struct Options {
    pub scoop: Option<PathBuf>,
    pub capture: Capture,
    pub diagnostics: bool,
    pub payload: usize,
    pub window: u64,
    pub frame_limit: usize,
    pub workload: Workload,
    pub sample_every: u64,
    pub interval: Duration,
    pub csv: Option<PathBuf>,
    pub budget_mib: u64,
    pub timeout: Duration,
}

pub fn positive(value: &OsStr) -> Result<u64> {
    value
        .to_str()
        .and_then(|s| s.parse().ok())
        .filter(|&n| n > 0)
        .ok_or_else(|| "expected a positive integer".into())
}

fn seconds(value: &OsStr) -> Result<Duration> {
    let d = Duration::try_from_secs_f64(value.to_str().ok_or("invalid time")?.parse()?)?;
    if d.is_zero() {
        return Err("expected a positive duration".into());
    }
    Ok(d)
}

pub fn parse() -> Result<Options> {
    let mut args = env::args_os().skip(1);
    let mut scoop = None;
    let mut direct = false;
    let mut diagnostics = false;
    let mut capture = None;
    let mut payload = 4096;
    let mut window = 32;
    let mut frame_limit = 262144;
    let mut requests = None;
    let mut duration = None;
    let mut warmup = None;
    let mut warmup_requests = None;
    let mut sample_every = 1000;
    let mut interval = Duration::from_secs(2);
    let mut csv = None;
    let mut budget_mib = 16;
    let mut timeout = Duration::from_secs(10);
    while let Some(arg) = args.next() {
        let flag = arg.to_str().ok_or("expected a flag")?;
        let (flag, inline) = match flag.split_once('=') {
            Some((key, _)) if matches!(key, "--direct" | "--diagnostics" | "--help" | "-h") => {
                return Err(format!("{key} takes no value").into());
            }
            Some((key, value)) => (key, Some(OsString::from(value))),
            None => (flag, None),
        };
        let value = || {
            inline
                .or_else(|| args.next())
                .ok_or_else(|| format!("missing value for {flag}"))
        };
        match flag {
            "--help" | "-h" => {
                println!("{HELP}");
                std::process::exit(0)
            }
            "--scoop" => scoop = Some(PathBuf::from(value()?)),
            "--direct" => direct = true,
            "--diagnostics" => diagnostics = true,
            "--capture" => {
                capture = Some(match value()?.to_str() {
                    Some("online") => Capture::Online,
                    Some("offline") => Capture::Offline,
                    Some("off") => Capture::Off,
                    _ => return Err("expected --capture online, offline or off".into()),
                })
            }
            "--payload-bytes" => payload = positive(&value()?)?.try_into()?,
            "--in-flight" => window = positive(&value()?)?,
            "--max-frame-bytes" => frame_limit = positive(&value()?)?.try_into()?,
            "--requests" => requests = Some(positive(&value()?)?),
            "--duration" => duration = Some(seconds(&value()?)?),
            "--warmup" => warmup = Some(seconds(&value()?)?),
            "--warmup-requests" => warmup_requests = Some(positive(&value()?)?),
            "--sample-every" => sample_every = positive(&value()?)?,
            "--sample-interval" => interval = seconds(&value()?)?,
            "--rss-csv" => csv = Some(PathBuf::from(value()?)),
            "--max-rss-growth-mib" => budget_mib = positive(&value()?)?,
            "--stall-timeout" => timeout = seconds(&value()?)?,
            _ => return Err(format!("unknown option {flag}, see --help").into()),
        }
    }
    let workload = if let Some(requests) = requests {
        if duration.is_some() || warmup.is_some() {
            return Err("--duration and --warmup cannot be used with --requests".into());
        }
        let warmup = warmup_requests.unwrap_or((requests / 10).min(100_000));
        if warmup >= requests {
            return Err("--warmup-requests must be lower than --requests".into());
        }
        Workload::Count { requests, warmup }
    } else {
        if warmup_requests.is_some() {
            return Err("--warmup-requests requires --requests".into());
        }
        let duration = duration.unwrap_or(Duration::from_secs(60));
        let warmup = warmup.unwrap_or(Duration::from_secs(10));
        if warmup >= duration {
            return Err("--warmup must be shorter than --duration".into());
        }
        Workload::Timed { duration, warmup }
    };
    if direct && (scoop.is_some() || diagnostics || capture.is_some_and(|c| c != Capture::Off)) {
        return Err("--direct cannot use Scoop, diagnostics or capture".into());
    }
    if !direct {
        scoop.get_or_insert_with(|| "target/release/emanciscoop".into());
    }
    let capture = capture.unwrap_or(if direct {
        Capture::Off
    } else {
        Capture::Offline
    });
    Ok(Options {
        scoop,
        capture,
        diagnostics,
        payload,
        window,
        frame_limit,
        workload,
        sample_every,
        interval,
        csv,
        budget_mib,
        timeout,
    })
}
