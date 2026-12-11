//! Test-only helpers shared by the auth modules' unit tests.

/// Serializes tests that flip the process-wide `console` colour switches.
///
/// `console` keeps colour enablement in globals, so a test that disables
/// colour while another asserts on styled output would make both flaky under a
/// multi-threaded runner. Every auth test module that touches the switches
/// takes this one lock, not a module-private copy: `nextest` isolates tests in
/// separate processes, but plain `cargo test` runs them in threads of one.
pub(crate) static COLOUR_LOCK: parking_lot::Mutex<()> = parking_lot::Mutex::new(());
