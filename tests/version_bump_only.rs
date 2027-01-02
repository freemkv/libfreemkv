//! `.github/scripts/version-bump-only.sh`: the short CI run needs a parent that passed in full.
#![cfg(unix)]

use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::process::Command;

// A command in `dir` that reads no configuration or repository of the caller's.
fn clean(program: &str, dir: &Path) -> Command {
    let mut c = Command::new(program);
    c.current_dir(dir)
        .env_remove("BEFORE")
        .env_remove("GIT_DIR")
        .env_remove("GIT_WORK_TREE")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_AUTHOR_NAME", "t")
        .env("GIT_AUTHOR_EMAIL", "t@example.com")
        .env("GIT_COMMITTER_NAME", "t")
        .env("GIT_COMMITTER_EMAIL", "t@example.com");
    c
}

fn git(dir: &Path, args: &[&str]) {
    let status = clean("git", dir).args(args).status().expect("git");
    assert!(status.success(), "git {args:?}");
}

fn commit(dir: &Path, version: &str, code: &str) {
    let write = |file: &str, text: String| std::fs::write(dir.join(file), text).expect("write");
    let version_line = format!("version = \"{version}\"\n");
    write("Cargo.toml", format!("[workspace.package]\n{version_line}"));
    let crates =
        ["aacs", "udf"].map(|c| format!("[[package]]\nname = \"freemkv-{c}\"\n{version_line}"));
    write("Cargo.lock", crates.join("\n"));
    write("code.rs", code.to_string());
    git(dir, &["add", "."]);
    git(dir, &["commit", "-q", "-m", version]);
}

// A repository whose HEAD is a bump. With `bump_parent`, its parent is one too.
fn repo(bump_parent: bool) -> tempfile::TempDir {
    let dir = tempfile::tempdir().expect("tempdir");
    let d = dir.path();
    git(d, &["init", "-q"]);
    commit(d, "1.0.0", "a");
    if bump_parent {
        commit(d, "1.0.1", "a");
    } else {
        commit(d, "1.0.0", "b");
    }
    commit(d, "1.0.2", if bump_parent { "a" } else { "b" });
    dir
}

// Whether the script passes `repo` when the API gives `reply` and `curl` exits `status`.
fn passes(repo: &Path, bin: &Path, reply: &str, status: u8) -> bool {
    std::fs::write(bin.join("reply"), reply).expect("reply");
    let script =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../.github/scripts/version-bump-only.sh");
    let path = std::env::var_os("PATH").unwrap_or_default();
    let path = std::iter::once(bin.to_path_buf()).chain(std::env::split_paths(&path));
    clean("bash", repo)
        .arg(script)
        .env("PATH", std::env::join_paths(path).expect("PATH"))
        .env("FAKE_REPLY", bin.join("reply"))
        .env("FAKE_STATUS", status.to_string())
        .env("GH_TOKEN", "t")
        .env("GITHUB_API_URL", "http://api.example.com")
        .env("GITHUB_REPOSITORY", "o/r")
        .env("GITHUB_REF_NAME", "dev")
        .env(
            "GITHUB_WORKFLOW_REF",
            "o/r/.github/workflows/ci.yml@refs/heads/dev",
        )
        .status()
        .expect("bash")
        .success()
}

#[test]
fn a_bump_needs_a_parent_that_passed() {
    let bin = tempfile::tempdir().expect("tempdir");
    let curl = bin.path().join("curl");
    let fake = "#!/bin/sh\ncat \"$FAKE_REPLY\"\nexit \"$FAKE_STATUS\"\n";
    std::fs::write(&curl, fake).expect("fake curl");
    std::fs::set_permissions(&curl, std::fs::Permissions::from_mode(0o755)).expect("chmod");
    let run = |conclusion: &str| {
        format!("{{\"total_count\": 1, \"workflow_runs\": [{{\"conclusion\": {conclusion}}}]}}")
    };
    let passed = run("\"success\"");
    let plain = repo(false);
    let (plain, bin) = (plain.path(), bin.path());
    assert!(passes(plain, bin, &passed, 0), "a parent that passed");
    let none = "{\"total_count\": 0, \"workflow_runs\": []}".to_string();
    for reply in [run("null"), run("\"failure\""), none] {
        assert!(!passes(plain, bin, &reply, 0), "{reply}");
    }
    assert!(!passes(plain, bin, &passed, 22), "the API cannot be asked");
    let bumped = repo(true);
    assert!(
        !passes(bumped.path(), bin, &passed, 0),
        "a parent that is a bump"
    );
    for file in ["code.rs", "Cargo.toml", "Cargo.lock"] {
        let dir = repo(false);
        let path = dir.path().join(file);
        let text = std::fs::read_to_string(&path).expect("read") + "# more\n";
        std::fs::write(&path, text).expect("write");
        git(dir.path(), &["add", "."]);
        git(dir.path(), &["commit", "-q", "--amend", "--no-edit"]);
        assert!(
            !passes(dir.path(), bin, &passed, 0),
            "more than a bump: {file}"
        );
    }
}
