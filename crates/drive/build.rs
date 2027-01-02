fn main() {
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
