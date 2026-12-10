///|
async fn upload_state(bucket : @objects.Bucket) -> (Int64, Int64, Int64) {
  guard bucket.status() is { "state": state, .. } else {
    raise @js.Invalid("object stream state")
  }
  (
    @js.integer_field(state, "messages"),
    @js.integer_field(state, "bytes"),
    @js.integer_field(state, "last_seq"),
  )
}

///|
async fn upload_rejected(f : async () -> Unit) -> Unit {
  assert_true(
    try {
      f()
      false
    } catch {
      @js.Api(_, _, description) => {
        assert_true(
          description.contains("bytes") || description.contains("maximum"),
        )
        true
      }
      error => raise error
    },
  )
}

///|
async fn upload_capacity(js : @js.JetStream) -> Unit {
  let bucket = @objects.create(js, "UP_C", max_bytes=400L)
  defer @async.protect_from_cancel(() => bucket.destroy())
  for _ in 0..<2 {
    let (_, _, previous_sequence) = upload_state(bucket)
    upload_rejected(() => ignore(bucket.put("asset", Bytes::make(100, b'x'))))
    let (messages, bytes, sequence) = upload_state(bucket)
    // A data chunk was accepted before metadata failed. Both counters must
    // return to zero, rather than merely hiding the object from the list.
    assert_true(sequence > previous_sequence)
    assert_eq(messages, 0L)
    assert_eq(bytes, 0L)
    assert_true(
      try {
        ignore(bucket.get_info("asset"))
        false
      } catch {
        @js.Api(404, _, _) => true
        error => raise error
      },
    )
    assert_true(bucket.list().is_empty())
  }
  ignore(bucket.put("asset", b""))
  assert_eq(bucket.get("asset"), b"")
  let fresh = @objects.create(js, "UP_F", max_bytes=400L)
  defer @async.protect_from_cancel(() => fresh.destroy())
  ignore(fresh.put("asset", b""))
  assert_eq(fresh.get("asset"), b"")
  let tiny = @objects.create(js, "UP_T", max_bytes=32L)
  defer @async.protect_from_cancel(() => tiny.destroy())
  upload_rejected(() => ignore(tiny.put("asset", Bytes::make(100, b'x'))))
  let (messages, bytes, _) = upload_state(tiny)
  assert_eq(messages, 0L)
  assert_eq(bytes, 0L)
  let overwrite = @objects.create(js, "UP_O")
  defer @async.protect_from_cancel(() => overwrite.destroy())
  let original = overwrite.put("asset", b"original bytes")
  let (before_messages, before_bytes, _) = upload_state(overwrite)
  guard overwrite.status() is { "config": Object(config), .. } else {
    raise @js.Invalid("object config")
  }
  let updated = config.copy()
  updated["max_bytes"] = @js.integer(before_bytes + 512L)
  ignore(js.update_stream("OBJ_UP_O", Json::object(updated)))
  for _ in 0..<2 {
    let (_, _, previous_sequence) = upload_state(overwrite)
    let mut sent = false
    upload_rejected(() => {
      ignore(
        overwrite.put_stream(
          "asset",
          () => {
            if sent {
              None
            } else {
              sent = true
              Some(Bytes::make(100, b'x'))
            }
          },
          description="x".repeat(2048),
        ),
      )
    })
    let (messages, bytes, sequence) = upload_state(overwrite)
    assert_true(sequence > previous_sequence)
    assert_eq(messages, before_messages)
    assert_eq(bytes, before_bytes)
    assert_eq(overwrite.get_info("asset").nuid, original.nuid)
    assert_eq(overwrite.get("asset"), b"original bytes")
  }
  // Cancel after a data chunk has been acknowledged but before metadata starts.
  let cancelled = @objects.create(js, "UP_CANCEL")
  defer @async.protect_from_cancel(() => cancelled.destroy())
  @async.with_task_group(group => {
    let ready = @async.Semaphore(1, initial_value=0)
    let mut calls = 0
    let task = group.spawn(() => {
      ignore(
        cancelled.put_stream("asset", () => {
          calls += 1
          if calls == 1 {
            return Some(b"cancelled upload")
          }
          ready.release()
          @async.sleep(10000)
          None
        }),
      )
    })
    ready.acquire()
    task.cancel()
    task.wait() catch {
      _ => ()
    }
  })
  let (messages, bytes, _) = upload_state(cancelled)
  assert_eq(messages, 0L)
  assert_eq(bytes, 0L)
  let mut sent = false
  assert_true(
    try {
      ignore(
        cancelled.put_stream(
          "oversize-meta",
          () => {
            if sent {
              None
            } else {
              sent = true
              Some(b"data")
            }
          },
          description="x".repeat(1048577),
        ),
      )
      false
    } catch {
      @client.InvalidOption(_) => true
      error => raise error
    },
  )
  let (messages, bytes, _) = upload_state(cancelled)
  assert_eq(messages, 0L)
  assert_eq(bytes, 0L)
  println(
    "object upload: repeated metadata capacity rejection, chunk rejection, empty retry, overwrite preservation and cancellation PASS",
  )
}
