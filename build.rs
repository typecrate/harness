// Cargo rebuild invalidation for the generated least-privilege Exa vault.
//
// The harness never bakes this artifact into Rust: the runtime loads it from the
// same manifest-relative path. This directive only makes Cargo notice when the
// scoped export changes its bytes (including first creation), so the next start
// recompiles as required. A missing file is valid on a standalone checkout; the
// runtime then fails search closed instead of build.rs failing the build.
fn main() {
    println!(
        "cargo::rerun-if-changed={}/build.rs",
        env!("CARGO_MANIFEST_DIR"),
    );
    println!(
        "cargo::rerun-if-changed={}/../../../config/vault/generated/services-exa.json",
        env!("CARGO_MANIFEST_DIR"),
    );
}
