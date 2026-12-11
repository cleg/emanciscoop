use std::ffi::OsString;

use crate::capture::{DEFAULT_FRAME_BYTES, MAX_FRAME_BYTES};

macro_rules! usage {
    ($extra:literal) => {
        concat!(
            "Usage: emanciscoop stdio --server <name> [--server-id <id>] [--agent <label>] --endpoint emancipe [--include-payloads] [--max-frame-bytes <bytes>]",
            $extra,
            " -- <command> [args...]"
        )
    };
}
#[cfg(debug_assertions)]
pub const USAGE: &str = usage!(" [--diagnostics]");
#[cfg(not(debug_assertions))]
pub const USAGE: &str = usage!("");
pub const MAX_LABEL_BYTES: usize = 1024;

pub fn version_string() -> String {
    format!(
        "emanciscoop {} ({})",
        env!("CARGO_PKG_VERSION"),
        env!("EMANCISCOOP_GIT_REV")
    )
}

pub enum Action {
    Run(Config),
    Help,
    Version,
}

pub struct Config {
    pub server: String,
    pub server_id: Option<String>,
    pub agent: Option<String>,
    pub include_payloads: bool,
    pub max_frame_bytes: usize,
    pub diagnostics: bool,
    pub command: Vec<OsString>,
}

fn parse_label(
    args: &mut impl Iterator<Item = OsString>,
    slot: &mut Option<String>,
    duplicate_err: &'static str,
    invalid_err: &'static str,
) -> Result<(), &'static str> {
    if slot.is_some() {
        return Err(duplicate_err);
    }
    let value = args
        .next()
        .and_then(|raw| raw.into_string().ok())
        .filter(|s| s != "--" && !s.trim().is_empty() && s.len() <= MAX_LABEL_BYTES)
        .ok_or(invalid_err)?;
    *slot = Some(value);
    Ok(())
}

pub fn parse(args: impl IntoIterator<Item = OsString>) -> Result<Action, &'static str> {
    let mut args = args.into_iter();
    match args.next().as_deref().and_then(|arg| arg.to_str()) {
        Some("--help" | "-h") => return Ok(Action::Help),
        Some("--version" | "-V") => return Ok(Action::Version),
        Some("stdio") => {}
        _ => return Err("expected the stdio transport"),
    }

    let mut server = None;
    let mut server_id = None;
    let mut agent = None;
    let mut endpoint = false;
    let mut include_payloads = false;
    let mut max_frame_bytes = None;
    let mut diagnostics = false;
    loop {
        match args.next().as_deref().and_then(|arg| arg.to_str()) {
            Some("--help" | "-h") => return Ok(Action::Help),
            Some("--version" | "-V") => return Ok(Action::Version),
            Some("--") => break,
            Some("--server") => parse_label(
                &mut args,
                &mut server,
                "duplicate --server flag",
                "expected a nonempty UTF-8 server name of at most 1024 bytes",
            )?,
            Some("--server-id") => parse_label(
                &mut args,
                &mut server_id,
                "duplicate --server-id flag",
                "expected a nonempty UTF-8 server ID of at most 1024 bytes",
            )?,
            Some("--agent") => parse_label(
                &mut args,
                &mut agent,
                "duplicate --agent flag",
                "expected a nonempty UTF-8 agent label of at most 1024 bytes",
            )?,
            Some("--endpoint") if !endpoint => {
                if args.next().as_deref().and_then(|arg| arg.to_str()) != Some("emancipe") {
                    return Err("expected the emancipe endpoint");
                }
                endpoint = true;
            }
            Some("--endpoint") => return Err("duplicate --endpoint flag"),
            Some("--max-frame-bytes") if max_frame_bytes.is_none() => {
                max_frame_bytes = Some(
                    args.next()
                        .and_then(|value| value.to_str()?.parse::<usize>().ok())
                        .filter(|size| (1..=MAX_FRAME_BYTES).contains(size))
                        .ok_or("--max-frame-bytes must be between 1 and 8388608")?,
                );
            }
            Some("--max-frame-bytes") => return Err("duplicate --max-frame-bytes flag"),
            Some("--diagnostics") if !diagnostics => diagnostics = true,
            Some("--diagnostics") => return Err("duplicate --diagnostics flag"),
            Some("--include-payloads") if !include_payloads => include_payloads = true,
            Some("--include-payloads") => return Err("duplicate --include-payloads flag"),
            _ => return Err("expected transport options followed by -- and the server command"),
        }
    }

    let server = server.ok_or("missing --server")?;
    if !endpoint {
        return Err("missing --endpoint emancipe");
    }
    let command: Vec<_> = args.collect();
    if command.first().is_none_or(|program| program.is_empty()) {
        return Err("missing server command");
    }

    Ok(Action::Run(Config {
        server,
        server_id,
        agent,
        include_payloads,
        max_frame_bytes: max_frame_bytes.unwrap_or(DEFAULT_FRAME_BYTES),
        diagnostics,
        command,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn os(args: &[&str]) -> Vec<OsString> {
        args.iter().map(OsString::from).collect()
    }

    #[test]
    fn preserves_child_args_after_separator() {
        let Action::Run(config) = parse(os(&[
            "stdio",
            "--server",
            "fixture",
            "--server-id",
            "srv-1",
            "--endpoint",
            "emancipe",
            "--",
            "/usr/bin/env",
            "--server",
            "child-arg",
            "--",
            "tail",
        ]))
        .unwrap() else {
            panic!("expected Run action");
        };

        assert_eq!(config.server, "fixture");
        assert_eq!(config.server_id.as_deref(), Some("srv-1"));
        assert!(!config.include_payloads);
        assert_eq!(
            config.command,
            os(&["/usr/bin/env", "--server", "child-arg", "--", "tail"])
        );
    }

    #[test]
    fn rejects_blank_separator_or_oversized_server_id() {
        let too_long = "a".repeat(MAX_LABEL_BYTES + 1);
        for bad_id in ["", "   ", "--", too_long.as_str()] {
            let result = parse(os(&[
                "stdio",
                "--server",
                "fixture",
                "--server-id",
                bad_id,
                "--endpoint",
                "emancipe",
                "--",
                "cmd",
            ]));
            assert!(result.is_err(), "expected error for server_id={bad_id:?}");
        }
    }

    #[test]
    fn rejects_duplicate_flags() {
        let result = parse(os(&[
            "stdio",
            "--server",
            "a",
            "--server",
            "b",
            "--endpoint",
            "emancipe",
            "--",
            "cmd",
        ]));
        assert!(result.is_err());
    }

    #[test]
    fn parses_version_flag() {
        assert!(matches!(parse(os(&["--version"])), Ok(Action::Version)));
        assert!(matches!(parse(os(&["-V"])), Ok(Action::Version)));
        assert!(version_string().starts_with("emanciscoop "));
    }
}
