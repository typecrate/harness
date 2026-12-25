//! Dedicated standalone chat profile.
//!
//! The implementation is shared with `server.rs`: flags, the single bind, the Harness REST/stream
//! dispatcher, the existing static mirror and graceful checkpoint all stay in one place. This target
//! only selects the chat configuration profile; it does not create a second generation engine or a
//! second static server.

#[allow(dead_code)]
#[path = "server.rs"]
mod standalone;

fn main() {
    std::process::exit(standalone::run_chat_server());
}
