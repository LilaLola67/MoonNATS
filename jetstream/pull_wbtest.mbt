///|
test "terminal pull counts distinguish undelivered and in-transit messages" {
  assert_eq(pull_completion_count(@wire.Headers::new(), 8, 3), 3)
  assert_eq(
    pull_completion_count(
      @wire.Headers::new(entries=[("Nats-Pending-Messages", "0")]),
      8,
      0,
    ),
    8,
  )
  assert_eq(
    pull_completion_count(
      @wire.Headers::new(entries=[("Nats-Pending-Messages", "5")]),
      8,
      0,
    ),
    3,
  )
  assert_eq(
    pull_completion_count(
      @wire.Headers::new(entries=[("Nats-Pending-Messages", "8")]),
      8,
      0,
    ),
    0,
  )
  for value in ["-1", "9", "invalid", "999999999999999999999999999999"] {
    let rejected = try
      pull_completion_count(
        @wire.Headers::new(entries=[("Nats-Pending-Messages", value)]),
        8,
        0,
      )
    catch {
      Invalid(_) => true
      error => raise error
    } noraise {
      _ => false
    }
    assert_true(rejected)
  }
}
