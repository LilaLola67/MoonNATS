///|
async fn cache_lifecycle(js : @js.JetStream) -> Unit {
  let name = "MN_CACHE_CLOSE"
  js.delete_stream("KV_" + name) catch {
    _ => ()
  }
  let bucket = @kv.create(js, name)
  defer @async.protect_from_cancel(() => bucket.destroy())
  ignore(bucket.put("config", b"before"))
  let cache = bucket.config_cache()
  ignore(cache.next())
  guard js.consumers("KV_" + name) is { "consumers": Array(consumers), .. } else {
    raise @js.Invalid("consumer list")
  }
  let consumer = js.consumer("KV_" + name, @js.text_field(consumers[0], "name"))
  @async.with_task_group(group => {
    let pending = group.spawn(() => cache_expect_closed(cache))
    @async.with_timeout(1000, () => {
      while @js.integer_field(consumer.info(), "num_waiting") == 0L {
        @async.sleep(1)
      }
    })
    cache.close()
    ignore(bucket.put("config", b"after-close"))
    pending.wait()
    assert_eq(@js.integer_field(js.consumers("KV_" + name), "total"), 0L)
  })
  cache.close()
  assert_eq(@js.integer_field(js.consumers("KV_" + name), "total"), 0L)
  cache_close_races(bucket)
  for mode in ["create", "snapshot", "cancel"] {
    cache_resync_close(bucket, mode)
  }
  println(
    "config cache lifecycle: queued reads, timeout, 404, in-flight CREATE/snapshot, cancellation, cleanup retry and idempotent close PASS",
  )
}

///|
async fn cache_expect_closed(cache : @kv.ConfigCache) -> Unit {
  assert_true(
    try {
      ignore(cache.next(timeout_ms=2000))
      false
    } catch {
      @js.Invalid(_) => true
      error => raise error
    },
  )
}

///|
fn cache_assert_closed(cache : @kv.ConfigCache) -> Unit raise {
  assert_true(!cache.ready())
  assert_true(cache.get("config") is None)
  assert_true(
    try {
      ignore(cache.snapshot())
      false
    } catch {
      @js.Invalid(_) => true
      error => raise error
    },
  )
}

///|
async fn cache_only_consumer(bucket : @kv.Bucket) -> @js.Consumer {
  let stream = "KV_" + bucket.name
  guard bucket.js.consumers(stream) is { "consumers": Array(consumers), .. } &&
    consumers.length() == 1 else {
    raise @js.Invalid("expected one cache consumer")
  }
  bucket.js.consumer(stream, @js.text_field(consumers[0], "name"))
}

///|
async fn cache_waiting(consumer : @js.Consumer) -> Unit {
  @async.with_timeout(2000, () => {
    while @js.integer_field(consumer.info(), "num_waiting") == 0L {
      @async.sleep(1)
    }
  })
}

///|
async fn cache_close_races(bucket : @kv.Bucket) -> Unit {
  for deleted in [false, true] {
    let cache = bucket.config_cache()
    ignore(cache.next())
    let consumer = cache_only_consumer(bucket)
    @async.with_task_group(group => {
      let pending = group.spawn(() => cache_expect_closed(cache))
      cache_waiting(consumer)
      assert_true(
        try {
          ignore(cache.next(timeout_ms=10))
          false
        } catch {
          @async.TimeoutError => true
          error => raise error
        },
      )
      let queued = group.spawn(() => cache_expect_closed(cache))
      if deleted {
        consumer.delete()
      }
      let closing = group.spawn(() => cache.close())
      cache.close()
      closing.wait()
      ignore(bucket.put("config", b"after-concurrent-close"))
      pending.wait()
      queued.wait()
    })
    cache.close()
    cache_assert_closed(cache)
    cache_expect_closed(cache)
    assert_eq(
      @js.integer_field(bucket.js.consumers("KV_" + bucket.name), "total"),
      0L,
    )
  }
}

///|
async fn cache_resync_close(bucket : @kv.Bucket, mode : String) -> Unit {
  let js = bucket.js
  let c = js.client
  let proxy = c.subscribe("$JS.CACHE_CLOSE.API.>")
  c.flush()
  defer @async.protect_from_cancel(() => c.unsubscribe(proxy))
  let mut creates = 0
  let mut deletes = 0
  let mut delete_failed = false
  let mut blocked = false
  let mut release = false
  @async.with_task_group(group => {
    group.spawn_bg(no_wait=true, () => {
      while true {
        let request = proxy.next()
        let suffix = request.subject["$JS.CACHE_CLOSE.API.".length():].to_owned()
        if suffix.has_prefix("CONSUMER.MSG.NEXT.") {
          c.publish(
            "$JS.API." + suffix,
            request.payload,
            reply_to=request.reply_to.unwrap(),
          )
          continue
        }
        if suffix.has_prefix("CONSUMER.DELETE.") {
          deletes += 1
          if creates == 2 && mode != "cancel" && !delete_failed {
            delete_failed = true
            c.reply(
              request, b"{\"error\":{\"code\":503,\"err_code\":10008,\"description\":\"injected cache delete failure\"}}",
            )
            continue
          }
        }
        let response = c.request("$JS.API." + suffix, request.payload)
        if suffix.has_prefix("CONSUMER.CREATE.") {
          creates += 1
        }
        if creates == 2 &&
          (
            (mode == "snapshot" && suffix.has_prefix("CONSUMER.INFO.")) ||
            (mode != "snapshot" && suffix.has_prefix("CONSUMER.CREATE."))
          ) {
          blocked = true
          while !release {
            @async.sleep(1)
          }
        }
        c.reply(request, response.payload)
      }
    })
    let proxied = @kv.open(
      @js.JetStream::new(c, domain="CACHE_CLOSE"),
      bucket.name,
    )
    let cache = proxied.config_cache()
    ignore(cache.next())
    let consumer = cache_only_consumer(bucket)
    let pending = group.spawn(allow_failure=true, () => {
      cache_expect_closed(cache)
    })
    cache_waiting(consumer)
    consumer.delete()
    @async.with_timeout(2000, () => {
      while !blocked {
        @async.sleep(1)
      }
    })
    if mode == "cancel" {
      pending.cancel()
    }
    let mut finished = false
    let closing = group.spawn(allow_failure=true, () => {
      cache.close()
      finished = true
    })
    @async.sleep(20)
    assert_true(!finished)
    cache_assert_closed(cache)
    release = true
    if mode == "cancel" {
      closing.wait()
      assert_true(
        try {
          pending.wait()
          false
        } catch {
          _ => true
        },
      )
    } else {
      assert_true(
        try {
          closing.wait()
          false
        } catch {
          @js.Api(503, _, _) => true
          error => raise error
        },
      )
      pending.wait()
      assert_eq(
        @js.integer_field(js.consumers("KV_" + bucket.name), "total"),
        1L,
      )
    }
    ignore(bucket.put("config", b"after-resync-close"))
    cache.close()
    let completed_deletes = deletes
    cache.close()
    assert_eq(deletes, completed_deletes)
    cache_expect_closed(cache)
    cache_assert_closed(cache)
    assert_eq(creates, 2)
    assert_eq(@js.integer_field(js.consumers("KV_" + bucket.name), "total"), 0L)
  })
}
