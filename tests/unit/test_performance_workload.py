from harness.performance_workload import event_stream, lifecycle_event_type


def test_workload_emits_order_lifecycle_types():
    assert [lifecycle_event_type(n) for n in range(1, 5)] == [
        "ORDER_PAID", "ORDER_SHIPPED", "ORDER_DELIVERED", "ORDER_UPDATED"
    ]
    events = list(event_stream("A", 6, orders=2, run_id="flow"))
    assert [e.sequence for e in events] == [1, 1, 2, 2, 3, 3]
