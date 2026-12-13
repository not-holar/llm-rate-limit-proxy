use std::env;
use std::path::PathBuf;
use std::process::Command;

fn main() {
    let manifest_dir = PathBuf::from(env::var_os("CARGO_MANIFEST_DIR").unwrap());
    let out_dir = PathBuf::from(env::var_os("OUT_DIR").unwrap());
    let frontend_dir = manifest_dir.join("crates/frontend");

    for path in [
        "Cargo.lock",
        "crates/frontend/Cargo.toml",
        "crates/frontend/Trunk.toml",
        "crates/frontend/index.html",
        "crates/frontend/style.css",
        "crates/frontend/src",
    ] {
        println!(
            "cargo:rerun-if-changed={}",
            manifest_dir.join(path).display()
        );
    }

    let dist_dir = out_dir.join("frontend-dist");
    let target_dir = out_dir.join("frontend-target");
    let status = Command::new("trunk")
        .args(["build", "--release", "--locked"])
        .arg("--dist")
        .arg(&dist_dir)
        .env("CARGO_TARGET_DIR", target_dir)
        .current_dir(frontend_dir)
        .status()
        .unwrap_or_else(|error| panic!("failed to start Trunk frontend build: {error}"));

    assert!(status.success(), "Trunk frontend build failed: {status}");
}
