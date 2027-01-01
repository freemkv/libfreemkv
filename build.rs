fn main() {
    emit_git_suffix();

    let target = std::env::var("CARGO_CFG_TARGET_OS").unwrap_or_default();
    if target == "macos" {
        println!("cargo:rustc-link-lib=framework=IOKit");
        println!("cargo:rustc-link-lib=framework=CoreFoundation");
        println!("cargo:rustc-link-lib=framework=DiskArbitration");

        let out_dir = std::env::var("OUT_DIR").unwrap();
        let obj = format!("{out_dir}/macos_shim.o");
        let lib = format!("{out_dir}/libmacos_scsi.a");

        // Build the shim for the TARGET arch, not the host's. A bare `cc` on an
        // Apple-Silicon CI runner defaults to arm64, so cross-building to
        // x86_64-apple-darwin would link a host-arch object against x86_64 Rust
        // code → "Undefined symbols for architecture x86_64". (Still raw `cc`,
        // not the `cc` crate, which breaks IOKit exclusive access.)
        let target_arch = std::env::var("CARGO_CFG_TARGET_ARCH").unwrap_or_default();
        let clang_arch: &str = if target_arch == "aarch64" {
            "arm64"
        } else {
            &target_arch // x86_64 → x86_64
        };

        // Match rustc's deployment target so the shim does not strongly link
        // symbols newer than the app promises to run on (IOMainPort is 12+).
        println!("cargo:rerun-if-env-changed=MACOSX_DEPLOYMENT_TARGET");
        let min_ver = std::env::var("MACOSX_DEPLOYMENT_TARGET").unwrap_or_else(|_| {
            if target_arch == "aarch64" {
                "11.0"
            } else {
                "10.12"
            }
            .to_string()
        });
        let min_flag = format!("-mmacosx-version-min={min_ver}");

        let cc_status = std::process::Command::new("cc")
            .args([
                "-arch",
                clang_arch,
                &min_flag,
                "-c",
                "src/scsi/macos_shim.c",
                "-o",
                &obj,
                "-Wall",
                "-O2",
            ])
            .status()
            .expect("failed to spawn cc for macos_shim.c");
        // `.status()` succeeding only means the process RAN. A real compile error
        // exits non-zero, and ignoring that left no object file, which surfaced
        // much later as an unexplained link failure against a missing symbol. The
        // shim is macOS-only and is neither linted nor compiled on the other two
        // platforms, so a mistake in it has exactly one chance to be noticed.
        assert!(cc_status.success(), "cc failed to compile macos_shim.c");

        let ar_status = std::process::Command::new("ar")
            .args(["rcs", &lib, &obj])
            .status()
            .expect("failed to spawn ar");
        assert!(ar_status.success(), "ar failed to create the static lib");

        println!("cargo:rustc-link-search=native={out_dir}");
        println!("cargo:rustc-link-lib=static=macos_scsi");
        println!("cargo:rerun-if-changed=src/scsi/macos_shim.c");
    } else if target == "freebsd" {
        build_freebsd_shim();
    }
}

/// Compile the libcam shim with the base system's compiler, against its CAM headers.
fn build_freebsd_shim() {
    let out_dir = std::env::var("OUT_DIR").unwrap();
    let obj = format!("{out_dir}/freebsd_shim.o");
    let lib = format!("{out_dir}/libfreebsd_scsi.a");
    let run = |program: &str, args: &[&str]| {
        let status = std::process::Command::new(program).args(args).status();
        let ok = status.is_ok_and(|s| s.success());
        assert!(ok, "{program} failed on src/scsi/freebsd_shim.c");
    };
    let source = "src/scsi/freebsd_shim.c";
    run(
        "cc",
        &["-c", source, "-o", &obj, "-fPIC", "-Wall", "-Wextra", "-O2"],
    );
    run("ar", &["rcs", &lib, &obj]);
    println!("cargo:rustc-link-search=native={out_dir}");
    println!("cargo:rustc-link-lib=static=freebsd_scsi");
    println!("cargo:rustc-link-lib=cam");
    println!("cargo:rerun-if-changed=src/scsi/freebsd_shim.c");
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
