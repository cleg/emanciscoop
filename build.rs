use std::path::PathBuf;
use std::process::Command;

fn main() {
    if let Some(git_dir) = git(&["rev-parse", "--git-dir"]).map(PathBuf::from) {
        let head = git_dir.join("HEAD");
        if head.exists() {
            println!("cargo:rerun-if-changed={}", head.display());
            if let Ok(contents) = std::fs::read_to_string(&head)
                && let Some(ref_path) = contents.trim().strip_prefix("ref: ")
            {
                let target = git_dir.join(ref_path);
                if target.exists() {
                    println!("cargo:rerun-if-changed={}", target.display());
                }
            }
        }
        let index = git_dir.join("index");
        if index.exists() {
            println!("cargo:rerun-if-changed={}", index.display());
        }
    }

    let revision = git(&["describe", "--always", "--dirty", "--exclude", "*"])
        .unwrap_or_else(|| "unknown".to_owned());
    println!("cargo:rustc-env=EMANCISCOOP_GIT_REV={revision}");
}

fn git(args: &[&str]) -> Option<String> {
    let output = Command::new("git").args(args).output().ok()?;
    if !output.status.success() {
        return None;
    }
    let text = String::from_utf8(output.stdout).ok()?;
    let trimmed = text.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_owned())
}
