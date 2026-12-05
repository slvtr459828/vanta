thread_local! { static X: std::cell::Cell<u8> = const { std::cell::Cell::new(0) }; }
