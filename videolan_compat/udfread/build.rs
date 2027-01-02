//! Gives the library the name that programs made for libudfread look for.

fn main() {
    println!("cargo::rerun-if-changed=build.rs");
    let var = |name| std::env::var(name).unwrap_or_default();
    if var("CARGO_CFG_TARGET_VENDOR") == "apple" {
        // A program refuses a library whose compatibility version is below the one it was
        // linked with, so this one is above all of theirs.
        for arg in [
            "-Wl,-install_name,@rpath/libudfread.3.dylib",
            "-Wl,-compatibility_version,20,-current_version,20",
        ] {
            println!("cargo::rustc-cdylib-link-arg={arg}");
        }
    } else if var("CARGO_CFG_TARGET_FAMILY") == "unix" {
        println!("cargo::rustc-cdylib-link-arg=-Wl,-soname,libudfread.so.3");
    }
}
