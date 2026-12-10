use std::path::Path;

const MAX_ANCESTORS: usize = 10;
const MAX_LABEL_BYTES: usize = 1024;

/// Detects the hosting MCP agent by walking up the parent process chain.
pub fn detect_from_ancestors() -> Option<String> {
    let mut pid = current_ppid()?;
    let mut visited = [0_u32; MAX_ANCESTORS];
    let mut count = 0;

    while pid > 1 && count < MAX_ANCESTORS {
        if visited[..count].contains(&pid) {
            break;
        }
        visited[count] = pid;
        count += 1;

        let Some(info) = process_info(pid) else {
            break;
        };
        if let Some(agent) = detect_from_process(info.path.as_deref(), &info.argv) {
            return truncate_label(&agent);
        }
        if info.ppid == 0 || info.ppid == pid {
            break;
        }
        pid = info.ppid;
    }
    None
}

/// Normalizes an MCP `initialize` `params.clientInfo.name` value into a display label.
pub fn normalize_client_name(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    let mapped = match trimmed.to_ascii_lowercase().as_str() {
        "claude-code" | "claude code" => "Claude Code",
        "claude-ai" | "claude-desktop" | "claude desktop" | "claude" => "Claude",
        "cursor" | "cursor-vscode" => "Cursor",
        "visual studio code" | "vscode" | "vs code" => "VS Code",
        "windsurf" | "codeium-windsurf" => "Windsurf",
        "codex" | "codex-cli" | "codex-mcp-client" | "openai-codex" => "Codex",
        "gemini" | "gemini-cli" => "Gemini CLI",
        "goose" | "goose-cli" | "goose-desktop" => "Goose",
        "zed" => "Zed",
        "opencode" => "OpenCode",
        "antigravity" | "agy" => "Antigravity",
        "cline" => "Cline",
        "roo-code" | "roo code" => "Roo Code",
        "kiro" => "Kiro",
        "aider" => "Aider",
        "amp" => "Amp",
        _ => trimmed,
    };
    truncate_label(mapped)
}

fn truncate_label(label: &str) -> Option<String> {
    let trimmed = label.trim();
    if trimmed.is_empty() {
        return None;
    }
    if trimmed.len() <= MAX_LABEL_BYTES {
        return Some(trimmed.to_owned());
    }
    let mut end = MAX_LABEL_BYTES;
    while end > 0 && !trimmed.is_char_boundary(end) {
        end -= 1;
    }
    (end > 0).then(|| trimmed[..end].to_owned())
}

fn detect_from_process(path: Option<&str>, argv: &[String]) -> Option<String> {
    if let Some(path) = path {
        if let Some(app) = app_bundle_name(path) {
            if !is_ignored_app(app) {
                return Some(normalize_app_name(app).to_owned());
            }
            return None;
        }
        if let Some(name) = Path::new(path).file_name().and_then(|n| n.to_str()) {
            let lower = name.to_ascii_lowercase();
            if let Some(known) = known_executable_agent(&lower) {
                return Some(known.to_owned());
            }
            if is_runtime(&lower) {
                if let Some(agent) = detect_from_runtime_argv(argv) {
                    return Some(agent.to_owned());
                }
            }
            if is_ignored_executable(&lower) {
                return None;
            }
        }
    }
    None
}

fn app_bundle_name(path: &str) -> Option<&str> {
    // Pick the outermost `.app` bundle (e.g. `Cursor.app` rather than `Cursor Helper.app`).
    for component in Path::new(path).components() {
        if let Some(name) = component.as_os_str().to_str()
            && let Some(bundle) = name.strip_suffix(".app")
            && !bundle.is_empty()
        {
            return Some(bundle);
        }
    }
    None
}

fn normalize_app_name(bundle: &str) -> &str {
    match bundle {
        "Visual Studio Code" | "Visual Studio Code - Insiders" => "VS Code",
        "Claude" => "Claude",
        "Cursor" => "Cursor",
        "Windsurf" => "Windsurf",
        "Zed" => "Zed",
        "Antigravity" => "Antigravity",
        "Goose" => "Goose",
        "Emancipe" => "Emancipe",
        "Kiro" => "Kiro",
        other => other,
    }
}

fn is_ignored_app(bundle: &str) -> bool {
    matches!(
        bundle.to_ascii_lowercase().as_str(),
        "terminal"
            | "iterm"
            | "iterm2"
            | "ghostty"
            | "warp"
            | "alacritty"
            | "wezterm"
            | "kitty"
            | "hyper"
            | "rio"
            | "tabby"
    )
}

fn known_executable_agent(lower_name: &str) -> Option<&'static str> {
    match lower_name {
        "claude" | "claude-code" => Some("Claude Code"),
        "codex" => Some("Codex"),
        "gemini" | "gemini-cli" => Some("Gemini CLI"),
        "goose" => Some("Goose"),
        "opencode" => Some("OpenCode"),
        "aider" => Some("Aider"),
        "amp" => Some("Amp"),
        "agy" | "antigravity" => Some("Antigravity"),
        "cline" => Some("Cline"),
        "kiro" => Some("Kiro"),
        "zed" => Some("Zed"),
        "cursor" => Some("Cursor"),
        "windsurf" => Some("Windsurf"),
        "code" => Some("VS Code"),
        _ => None,
    }
}

fn is_runtime(lower_name: &str) -> bool {
    matches!(lower_name, "node" | "nodejs" | "bun" | "deno" | "electron")
        || lower_name.starts_with("python")
        || lower_name.starts_with("ruby")
}

fn is_ignored_executable(lower_name: &str) -> bool {
    matches!(
        lower_name,
        "sh" | "bash"
            | "zsh"
            | "fish"
            | "dash"
            | "tcsh"
            | "csh"
            | "env"
            | "npx"
            | "npm"
            | "pnpm"
            | "yarn"
            | "bunx"
            | "uv"
            | "uvx"
            | "pipx"
            | "mise"
            | "asdf"
            | "direnv"
            | "timeout"
            | "caffeinate"
            | "login"
            | "sudo"
            | "tmux"
            | "screen"
            | "osascript"
            | "open"
            | "emanciscoop"
            | "launchd"
            | "init"
            | "systemd"
    )
}

fn detect_from_runtime_argv(argv: &[String]) -> Option<&'static str> {
    for arg in argv.iter().skip(1) {
        let lower = arg.to_ascii_lowercase();
        if lower.contains("claude-code") || lower.contains("@anthropic-ai/claude") {
            return Some("Claude Code");
        }
        if lower.contains("gemini-cli") || lower.contains("@google/gemini") {
            return Some("Gemini CLI");
        }
        if lower.contains("@openai/codex") || lower.ends_with("/codex") || lower == "codex" {
            return Some("Codex");
        }
        if lower.contains("opencode") {
            return Some("OpenCode");
        }
        if lower.contains("goose") {
            return Some("Goose");
        }
        if lower.contains("cline") {
            return Some("Cline");
        }
        if lower.contains("roo-code") {
            return Some("Roo Code");
        }
        if lower.contains("aider") {
            return Some("Aider");
        }
        if lower.contains("@sourcegraph/amp") || lower.ends_with("/amp") {
            return Some("Amp");
        }
        if lower.contains("mcp-inspector") || lower.contains("@modelcontextprotocol/inspector") {
            return Some("MCP Inspector");
        }
    }
    None
}

struct ProcessInfo {
    ppid: u32,
    path: Option<String>,
    argv: Vec<String>,
}

#[cfg(unix)]
fn current_ppid() -> Option<u32> {
    let ppid = unsafe { libc::getppid() };
    (ppid > 1).then_some(ppid as u32)
}

#[cfg(not(unix))]
fn current_ppid() -> Option<u32> {
    None
}

#[cfg(target_os = "macos")]
fn process_info(pid: u32) -> Option<ProcessInfo> {
    use std::ffi::CStr;
    use std::mem::{MaybeUninit, size_of};

    let mut bsd = MaybeUninit::<libc::proc_bsdinfo>::zeroed();
    let size = size_of::<libc::proc_bsdinfo>() as libc::c_int;
    let written = unsafe {
        libc::proc_pidinfo(
            pid as libc::c_int,
            libc::PROC_PIDTBSDINFO,
            0,
            bsd.as_mut_ptr().cast(),
            size,
        )
    };
    if written != size {
        return None;
    }
    let bsd = unsafe { bsd.assume_init() };

    let mut path_buf = [0_u8; libc::PROC_PIDPATHINFO_MAXSIZE as usize];
    let path_len = unsafe {
        libc::proc_pidpath(
            pid as libc::c_int,
            path_buf.as_mut_ptr().cast(),
            path_buf.len() as u32,
        )
    };
    let path = if path_len > 0 {
        CStr::from_bytes_until_nul(&path_buf[..=path_len as usize])
            .ok()
            .and_then(|s| s.to_str().ok())
            .map(ToOwned::to_owned)
    } else {
        None
    };

    let needs_argv = path
        .as_deref()
        .and_then(|p| Path::new(p).file_name())
        .and_then(|n| n.to_str())
        .is_some_and(|name| is_runtime(&name.to_ascii_lowercase()));

    let argv = if needs_argv {
        macos_argv(pid).unwrap_or_default()
    } else {
        Vec::new()
    };

    Some(ProcessInfo {
        ppid: bsd.pbi_ppid,
        path,
        argv,
    })
}

#[cfg(target_os = "macos")]
fn macos_argv(pid: u32) -> Option<Vec<String>> {
    let mut mib = [libc::CTL_KERN, libc::KERN_PROCARGS2, pid as libc::c_int];
    let mut size: usize = 0;
    let status = unsafe {
        libc::sysctl(
            mib.as_mut_ptr(),
            mib.len() as libc::c_uint,
            std::ptr::null_mut(),
            &mut size,
            std::ptr::null_mut(),
            0,
        )
    };
    if status != 0 || size < 4 {
        return None;
    }
    let capped = size.min(16 * 1024);
    let mut buf = vec![0_u8; capped];
    let mut actual = capped;
    let status = unsafe {
        libc::sysctl(
            mib.as_mut_ptr(),
            mib.len() as libc::c_uint,
            buf.as_mut_ptr().cast(),
            &mut actual,
            std::ptr::null_mut(),
            0,
        )
    };
    if status != 0 || actual < 4 {
        return None;
    }
    let argc = i32::from_ne_bytes(buf[..4].try_into().ok()?);
    if argc <= 0 {
        return None;
    }
    let data = &buf[4..actual];
    // Skip exec_path (NUL-terminated) and trailing NUL padding before argv[0].
    let exec_end = data.iter().position(|&b| b == 0)?;
    let mut pos = exec_end;
    while pos < data.len() && data[pos] == 0 {
        pos += 1;
    }

    let mut args = Vec::with_capacity((argc as usize).min(16));
    for _ in 0..(argc as usize).min(16) {
        if pos >= data.len() {
            break;
        }
        let rel_end = data[pos..].iter().position(|&b| b == 0).unwrap_or(data.len() - pos);
        if let Ok(arg) = std::str::from_utf8(&data[pos..pos + rel_end]) {
            args.push(arg.to_owned());
        }
        pos += rel_end + 1;
    }
    Some(args)
}

#[cfg(target_os = "linux")]
fn process_info(pid: u32) -> Option<ProcessInfo> {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    let after_comm = stat.rfind(')')? + 2;
    let mut fields = stat.get(after_comm..)?.split_whitespace();
    let _state = fields.next()?;
    let ppid = fields.next()?.parse::<u32>().ok()?;
    let path = std::fs::read_link(format!("/proc/{pid}/exe"))
        .ok()
        .and_then(|p| p.into_os_string().into_string().ok());
    let needs_argv = path
        .as_deref()
        .and_then(|p| Path::new(p).file_name())
        .and_then(|n| n.to_str())
        .is_some_and(|name| is_runtime(&name.to_ascii_lowercase()));
    let argv = if needs_argv {
        std::fs::read(format!("/proc/{pid}/cmdline"))
            .ok()
            .map(|bytes| {
                bytes
                    .split(|&b| b == 0)
                    .filter(|s| !s.is_empty())
                    .take(16)
                    .filter_map(|s| std::str::from_utf8(s).ok().map(ToOwned::to_owned))
                    .collect()
            })
            .unwrap_or_default()
    } else {
        Vec::new()
    };
    Some(ProcessInfo { ppid, path, argv })
}

#[cfg(not(any(target_os = "macos", target_os = "linux")))]
fn process_info(_pid: u32) -> Option<ProcessInfo> {
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn detects_macos_app_bundles_and_skips_terminals() {
        assert_eq!(
            detect_from_process(
                Some("/Applications/Cursor.app/Contents/Frameworks/Cursor Helper.app/Contents/MacOS/Cursor Helper"),
                &[]
            )
            .as_deref(),
            Some("Cursor")
        );
        assert_eq!(
            detect_from_process(
                Some("/Applications/Visual Studio Code.app/Contents/MacOS/Electron"),
                &[]
            )
            .as_deref(),
            Some("VS Code")
        );
        assert_eq!(
            detect_from_process(Some("/Applications/Ghostty.app/Contents/MacOS/ghostty"), &[]),
            None
        );
    }

    #[test]
    fn detects_cli_and_runtime_agents() {
        assert_eq!(
            detect_from_process(Some("/Users/dev/.local/bin/codex"), &[]).as_deref(),
            Some("Codex")
        );
        assert_eq!(
            detect_from_process(
                Some("/opt/homebrew/bin/node"),
                &[
                    "node".into(),
                    "/opt/homebrew/lib/node_modules/@anthropic-ai/claude-code/cli.js".into(),
                ]
            )
            .as_deref(),
            Some("Claude Code")
        );
        assert_eq!(detect_from_process(Some("/bin/zsh"), &[]), None);
    }

    #[test]
    fn normalizes_initialize_client_names() {
        assert_eq!(normalize_client_name("claude-code").as_deref(), Some("Claude Code"));
        assert_eq!(normalize_client_name("cursor-vscode").as_deref(), Some("Cursor"));
        assert_eq!(normalize_client_name("CustomAgent").as_deref(), Some("CustomAgent"));
        assert_eq!(normalize_client_name("   "), None);
    }
}
