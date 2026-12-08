fn assert_send<T: Send>(_: T) {}

#[test]
fn timers_are_send() {
    assert_send(crawl4rs_async::sleep(std::time::Duration::from_millis(1)));
    assert_send(crawl4rs_async::timeout(
        std::time::Duration::from_millis(1),
        async { 1u8 },
    ));
    assert_send(crawl4rs_async::timeout_at(
        crawl4rs_async::Instant::now() + std::time::Duration::from_millis(1),
        async { 1u8 },
    ));
}
