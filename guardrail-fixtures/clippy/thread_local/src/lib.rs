//! Fixture: vi phạm đúng một luật, mong đợi lint `clippy::disallowed_macros`.
thread_local! { pub static X: std::cell::Cell<u8> = const { std::cell::Cell::new(0) }; }
