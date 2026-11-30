///|
async fn ordered_lifecycle(js : @js.JetStream) -> Unit {
  let stream = "MN_ORDERED_CLOSE"
  let subject = "ordered.close"
  js.delete_stream(stream) catch {
    _ => ()
  }
  ignore(js.create_stream(stream, [subject], storage="memory"))
  defer @async.protect_from_cancel(() => js.delete_stream(stream))
  ignore(js.publish(subject, b"before"))
  let reader = js.ordered_consumer(stream, filter=subject)
  let first = reader.next()
  let consumer = js.consumer(stream, @js.metadata(first).consumer)
  @async.with_task_group(group => {
    let pending = group.spawn(() => {
      try {
        ignore(reader.next(timeout_ms=2000))
        false
      } catch {
        @js.Invalid(_) => true
        error => raise error
      }
    })
    @async.with_timeout(1000, () => {
      while @js.integer_field(consumer.info(), "num_waiting") == 0L {
        @async.sleep(1)
      }
    })
    reader.close()
    ignore(js.publish(subject, b"after-close"))
    assert_true(pending.wait())
  })
  reader.close()
  assert_eq(@js.integer_field(js.consumers(stream), "total"), 0L)
  ordered_close_races(js, stream, subject)
  ordered_reset_close(js, stream, subject)
  println(
    "ordered lifecycle: pending/queued reads, timeout, cancellation, 404 reset and concurrent close PASS",
  )
}

///|
async fn ordered_expect_closed(reader : @js.OrderedReader) -> Unit {
  assert_true(
    try {
      ignore(reader.next(timeout_ms=2000))
      false
    } catch {
      @js.Invalid(_) => true
      error => raise error
    },
  )
}

///|
async fn ordered_close_races(
  js : @js.JetStream,
  stream : String,
  subject : String,
) -> Unit {
  for deleted in [false, true] {
    let reader = js.ordered_consumer(stream, filter=subject)
    while (try {
            ignore(reader.next(timeout_ms=30))
            true
          } catch {
            @async.TimeoutError => false
            error => raise error
          }) {

    }
    ignore(js.publish(subject, b"probe"))
    let consumer = js.consumer(stream, @js.metadata(reader.next()).consumer)
    @async.with_task_group(group => {
      let pending = group.spawn(() => ordered_expect_closed(reader))
      @async.with_timeout(1000, () => {
        while @js.integer_field(consumer.info(), "num_waiting") == 0L {
          @async.sleep(1)
        }
      })
      assert_true(
        try {
          ignore(reader.next(timeout_ms=10))
          false
        } catch {
          @async.TimeoutError => true
          error => raise error
        },
      )
      let queued = group.spawn(() => ordered_expect_closed(reader))
      if deleted {
        consumer.delete()
      }
      let closing = group.spawn(() => reader.close())
      reader.close()
      closing.wait()
      ignore(js.publish(subject, b"after-concurrent-close"))
      pending.wait()
      queued.wait()
    })
    ordered_expect_closed(reader)
    assert_eq(@js.integer_field(js.consumers(stream), "total"), 0L)
  }
  let reader = js.ordered_consumer(stream, filter=subject)
  @async.with_task_group(group => {
    let pending = group.spawn(() => ignore(reader.next(timeout_ms=2000)))
    @async.sleep(20)
    pending.cancel()
    pending.wait() catch {
      _ => ()
    }
  })
  reader.close()
  ordered_expect_closed(reader)
  assert_eq(@js.integer_field(js.consumers(stream), "total"), 0L)
}

///|
async fn ordered_reset_close(
  js : @js.JetStream,
  stream : String,
  subject : String,
) -> Unit {
  let c = js.client
  ignore(js.api("STREAM.PURGE." + stream))
  ignore(js.publish(subject, b"reset-seed"))
  let proxy = c.subscribe("$JS.ORDERED_CLOSE.API.>")
  c.flush()
  defer @async.protect_from_cancel(() => c.unsubscribe(proxy))
  let mut creates = 0
  let mut blocked = false
  let mut release = false
  let mut delete_failed = false
  let mut deletes = 0
  @async.with_task_group(group => {
    group.spawn_bg(no_wait=true, () => {
      while true {
        let request = proxy.next()
        let suffix = request.subject["$JS.ORDERED_CLOSE.API.".length():].to_owned()
        if suffix.has_prefix("CONSUMER.DELETE.") {
          deletes += 1
        }
        if suffix.has_prefix("CONSUMER.MSG.NEXT.") {
          c.publish(
            "$JS.API." + suffix,
            request.payload,
            reply_to=request.reply_to.unwrap(),
          )
          continue
        }
        if creates == 2 &&
          suffix.has_prefix("CONSUMER.DELETE.") &&
          !delete_failed {
          delete_failed = true
          c.reply(
            request, b"{\"error\":{\"code\":503,\"err_code\":10008,\"description\":\"injected delete failure\"}}",
          )
          continue
        }
        let response = c.request("$JS.API." + suffix, request.payload)
        if suffix.has_prefix("CONSUMER.CREATE.") {
          creates += 1
          if creates == 2 {
            blocked = true
            while !release {
              @async.sleep(1)
            }
          }
        }
        let reply_to = response.reply_to
        c.publish(
          request.reply_to.unwrap(),
          response.payload,
          reply_to?,
          headers=response.headers,
        )
      }
    })
    let reader = @js.JetStream::new(c, domain="ORDERED_CLOSE").ordered_consumer(
      stream,
      filter=subject,
    )
    let first = reader.next()
    let consumer = js.consumer(stream, @js.metadata(first).consumer)
    let pending = group.spawn(() => ordered_expect_closed(reader))
    @async.with_timeout(1000, () => {
      while @js.integer_field(consumer.info(), "num_waiting") == 0L {
        @async.sleep(1)
      }
    })
    consumer.delete()
    @async.with_timeout(1000, () => {
      while !blocked {
        @async.sleep(1)
      }
    })
    let mut finished = false
    let closing = group.spawn(allow_failure=true, () => {
      reader.close()
      finished = true
    })
    @async.sleep(20)
    assert_true(!finished)
    release = true
    assert_true(
      try {
        closing.wait()
        false
      } catch {
        @js.Api(503, _, _) => true
        error => raise error
      },
    )
    ignore(js.publish(subject, b"after-reset-close"))
    pending.wait()
    assert_eq(@js.integer_field(js.consumers(stream), "total"), 1L)
    reader.close()
    let completed_deletes = deletes
    reader.close()
    assert_eq(deletes, completed_deletes)
    assert_eq(creates, 2)
    assert_eq(@js.integer_field(js.consumers(stream), "total"), 0L)
  })
}
