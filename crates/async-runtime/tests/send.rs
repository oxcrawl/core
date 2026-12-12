fn assert_send<T: Send>(_: T) {}

#[test]
fn timers_are_send() {
    assert_send(oxcrawl_async::sleep(std::time::Duration::from_millis(1)));
    assert_send(oxcrawl_async::timeout(
        std::time::Duration::from_millis(1),
        async { 1u8 },
    ));
    assert_send(oxcrawl_async::timeout_at(
        oxcrawl_async::Instant::now() + std::time::Duration::from_millis(1),
        async { 1u8 },
    ));
}
