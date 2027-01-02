fn main() {
    emit_git_suffix();
}

/// Bake the git short hash into the build as `GIT_SUFFIX` so any muxed MKV or
/// FVI index is traceable to the exact source revision (e.g. ` (g835cc99)`).
/// Empty when git or the crate's own checkout is unavailable (a vendored copy, a source
/// archive), leaving just the package version. Always emitted so `env!("GIT_SUFFIX")`
/// resolves on every target.
fn emit_git_suffix() {
    // Version label for the muxing-app / FVI generator tag. `FREEMKV_BUILD_LABEL`
    // overrides the Cargo package version when set (non-empty) — used to stamp a
    // pre-release/test build without bumping Cargo.toml and disturbing the
    // tag-pinned [patch] version matching. Unset → the package version.
    let version = std::env::var("FREEMKV_BUILD_LABEL")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .or_else(|| std::env::var("CARGO_PKG_VERSION").ok())
        .unwrap_or_default();
    println!("cargo:rustc-env=FREEMKV_VERSION={version}");
    println!("cargo:rerun-if-env-changed=FREEMKV_BUILD_LABEL");

    let suffix = git(&["rev-parse", "--short=7", "HEAD"])
        .map(|h| format!(" (g{h})"))
        .unwrap_or_default();
    println!("cargo:rustc-env=GIT_SUFFIX={suffix}");

    // Re-run when HEAD (or the branch it points at) moves so the stamp stays
    // current without a clean rebuild.
    let branch = git(&["symbolic-ref", "-q", "HEAD"]);
    for name in ["HEAD", "logs/HEAD", "packed-refs"]
        .into_iter()
        .chain(branch.as_deref())
    {
        if let Some(path) = git(&["rev-parse", "--git-path", name])
            && std::path::Path::new(&path).exists()
        {
            println!("cargo:rerun-if-changed={path}");
        }
    }
}

// What git says about this crate's own checkout; `None` without one.
fn git(args: &[&str]) -> Option<String> {
    // A vendored copy inside another repository is not that repository.
    if !std::path::Path::new(".git").exists() {
        return None;
    }
    let mut command = std::process::Command::new("git");
    for var in [
        "GIT_DIR",
        "GIT_WORK_TREE",
        "GIT_COMMON_DIR",
        "GIT_INDEX_FILE",
    ] {
        command.env_remove(var);
    }
    let out = command.args(args).output().ok()?;
    if !out.status.success() {
        return None;
    }
    let answer = String::from_utf8(out.stdout).ok()?.trim().to_string();
    (!answer.is_empty()).then_some(answer)
}
