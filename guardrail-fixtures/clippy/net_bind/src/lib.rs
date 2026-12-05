//! Fixture: vi phạm đúng một luật, mong đợi lint `clippy::disallowed_methods`.
pub fn f() {
    let _ = std::net::TcpListener::bind("127.0.0.1:0");
}
