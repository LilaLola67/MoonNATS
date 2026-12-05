///|
priv struct ReaderCase {
  read : async () -> Unit
  close : async () -> Unit
}

///|
async fn expect_reader_closed(reader : ReaderCase) -> Unit {
  assert_true(
    try {
      (reader.read)()
      false
    } catch {
      @js.Invalid(_) => true
      error => raise error
    },
  )
}

///|
async fn reader_close_case(
  js : @js.JetStream,
  stream : String,
  reader : ReaderCase,
) -> Unit {
  @async.with_task_group(group => {
    let pending = group.spawn(() => expect_reader_closed(reader))
    @async.sleep(10)
    let queued = group.spawn(() => expect_reader_closed(reader))
    (reader.close)()
    pending.wait()
    queued.wait()
  })
  (reader.close)()
  expect_reader_closed(reader)
  assert_eq(@js.integer_field(js.consumers(stream), "total"), 0L)
}

///|
async fn scope_regressions(js : @js.JetStream) -> Unit {
  let id = js.client.new_inbox().replace_all(old=".", new="_")
  let bucket = @kv.create(js, "SCOPE_" + id, history=4)
  defer @async.protect_from_cancel(() => bucket.destroy())
  let stream = "KV_" + bucket.name
  let existing = js.add_consumer(
    stream,
    "keep-existing",
    @js.ConsumerConfig::new(),
  )
  assert_true(
    try {
      ignore(js.push_consumer(stream, "keep-existing", ack_policy=@js.NoAck))
      false
    } catch {
      @js.Api(_, _, _) => true
      error => raise error
    },
  )
  assert_true(
    existing.info() is { "config": { "ack_policy": "explicit", .. }, .. },
  )
  existing.delete()
  let filter = "$KV." + bucket.name + ".>"
  let push = js.push_consumer(
    stream,
    "push",
    filter~,
    ack_policy=@js.NoAck,
    deliver_policy="new",
  )
  reader_close_case(js, stream, {
    read: () => ignore(push.next()),
    close: () => push.close(),
  })
  let watch = bucket.watch(updates_only=true)
  reader_close_case(js, stream, {
    read: () => ignore(watch.next()),
    close: () => watch.close(),
  })
  let deleted = js.push_consumer(
    stream,
    "deleted",
    filter~,
    ack_policy=@js.NoAck,
  )
  deleted.consumer.delete()
  deleted.close()
  deleted.close()
  ignore(bucket.put("buffered", b"queued before close"))
  let buffered = bucket.watch()
  js.client.flush()
  buffered.close()
  expect_reader_closed({
    read: () => ignore(buffered.next()),
    close: () => buffered.close(),
  })
  scope_faults(js, bucket)
  object_metadata_cases(js)
  micro_stop_case(js.client)
  pagination_case(js.client)
  request_and_resource_cases(js)
  println(
    "scope regressions: watcher close/cleanup, partial history/list, object metadata lifecycle, service stop and paginated APIs PASS",
  )
}

///|
async fn request_and_resource_cases(js : @js.JetStream) -> Unit {
  let c = js.client
  let baseline = c.statistics().subscriptions
  let silent = c.subscribe("scope." + c.new_inbox())
  c.flush()
  assert_true(
    try {
      ignore(c.request(silent.subject, b"timeout", timeout_ms=20))
      false
    } catch {
      @async.TimeoutError => true
      error => raise error
    },
  )
  assert_eq(c.statistics().subscriptions, baseline + 1)
  @async.with_task_group(group => {
    let pending = group.spawn(() => {
      ignore(c.request(silent.subject, b"cancel", timeout_ms=2000))
    })
    @async.with_timeout(1000, () => {
      while c.statistics().subscriptions != baseline + 2 {
        @async.sleep(1)
      }
    })
    pending.cancel()
    pending.wait() catch {
      _ => ()
    }
  })
  c.unsubscribe(silent)
  assert_eq(c.statistics().subscriptions, baseline)
  let name = "CONFIG_" + c.new_inbox().replace_all(old=".", new="_")
  let subject = "scope.config." + name
  ignore(
    js.add_stream(
      name,
      @js.StreamConfig::new([subject], storage=@js.Memory, max_messages=10L),
    ),
  )
  defer @async.protect_from_cancel(() => js.delete_stream(name))
  ignore(
    js.update_stream(
      name,
      @js.StreamConfig::new([subject], storage=@js.Memory, max_messages=20L).to_json(),
    ),
  )
  assert_true(
    js.stream_info(name) is { "config": { "max_msgs": Number(20, ..), .. }, .. },
  )
  let consumer = js.add_consumer(
    name,
    "worker",
    @js.ConsumerConfig::new(filter=subject),
  )
  consumer.update(
    @js.ConsumerConfig::new(filter=subject, max_ack_pending=20).to_json(),
  )
  assert_true(
    consumer.info()
    is {
      "config": {
        "max_ack_pending": Number(20, ..),
        "durable_name": "worker",
        ..
      },
      ..
    },
  )
  let identity : Json = { "name": "different", "ack_policy": "explicit" }
  assert_true(
    try {
      consumer.update(identity)
      false
    } catch {
      @js.Invalid("consumer identity cannot be changed") => true
      error => raise error
    },
  )
  consumer.delete()
}

///|
async fn scope_faults(js : @js.JetStream, bucket : @kv.Bucket) -> Unit {
  let c = js.client
  let proxy = c.subscribe("$JS.SCOPE_AUDIT.API.>")
  c.flush()
  defer @async.protect_from_cancel(() => c.unsubscribe(proxy))
  let forwarded = @js.JetStream::new(c, domain="SCOPE_AUDIT")
  let stream = "KV_" + bucket.name
  let mut fail_create = false
  let mut fail_delete = false
  let mut partial = false
  let mut deletes = 0
  @async.with_task_group(group => {
    group.spawn_bg(no_wait=true, () => {
      while true {
        let request = proxy.next()
        let suffix = request.subject["$JS.SCOPE_AUDIT.API.".length():].to_owned()
        if suffix.has_prefix("CONSUMER.DELETE.") {
          deletes += 1
          if fail_delete {
            fail_delete = false
            c.reply(
              request, b"{\"error\":{\"code\":503,\"err_code\":10008,\"description\":\"injected delete failure\"}}",
            )
            continue
          }
        }
        if partial && suffix.has_prefix("CONSUMER.MSG.NEXT.") {
          guard @js.decode_json(request.payload) is Object(data) else {
            raise @js.Invalid("pull payload")
          }
          let batch = @js.integer_field(Json::object(data), "batch")
          data["batch"] = 1
          c.publish(
            "$JS.API." + suffix,
            @utf8.encode(Json::object(data).stringify()),
            reply_to=request.reply_to.unwrap(),
          )
          c.flush()
          c.publish(request.reply_to.unwrap(), b"", headers={
            status: Some(408),
            description: "Request Timeout",
            entries: [("Nats-Pending-Messages", (batch - 1L).to_string())],
          })
          continue
        }
        if suffix.has_prefix("CONSUMER.MSG.NEXT.") {
          c.publish(
            "$JS.API." + suffix,
            request.payload,
            reply_to=request.reply_to.unwrap(),
          )
          continue
        }
        let response = c.request("$JS.API." + suffix, request.payload)
        if fail_create && suffix.has_prefix("CONSUMER.CREATE.") {
          fail_create = false
          c.reply(
            request, b"{\"error\":{\"code\":503,\"err_code\":10008,\"description\":\"lost create outcome\"}}",
          )
          continue
        }
        c.publish(
          request.reply_to.unwrap(),
          response.payload,
          headers=response.headers,
        )
      }
    })
    for kind in ["push", "kv", "object"] {
      let target = if kind == "object" { "OBJ_" + bucket.name } else { stream }
      let objects = @objects.create(js, bucket.name)
      fail_create = true
      assert_true(
        try {
          if kind == "push" {
            ignore(
              forwarded.push_consumer(stream, "failed", ack_policy=@js.NoAck),
            )
          } else if kind == "kv" {
            ignore(@kv.open(forwarded, bucket.name).watch())
          } else {
            ignore(@objects.open(forwarded, bucket.name).watch())
          }
          false
        } catch {
          @js.Api(503, _, _) => true
          error => raise error
        },
      )
      assert_eq(@js.integer_field(js.consumers(target), "total"), 0L)
      objects.destroy()
    }
    let push = forwarded.push_consumer(
      stream,
      "retry",
      ack_policy=@js.NoAck,
      deliver_policy="new",
    )
    fail_delete = true
    assert_true(
      try {
        push.close()
        false
      } catch {
        @js.Api(503, _, _) => true
        error => raise error
      },
    )
    expect_reader_closed({
      read: () => ignore(push.next()),
      close: () => push.close(),
    })
    assert_eq(@js.integer_field(js.consumers(stream), "total"), 1L)
    push.close()
    let done = deletes
    push.close()
    assert_eq(deletes, done)
    let watch = @kv.open(forwarded, bucket.name).watch(updates_only=true)
    fail_delete = true
    assert_true(
      try {
        watch.close()
        false
      } catch {
        @js.Api(503, _, _) => true
        error => raise error
      },
    )
    watch.close()
    watch.close()
    assert_eq(@js.integer_field(js.consumers(stream), "total"), 0L)
    for text in ["one", "two", "three"] {
      ignore(bucket.put("history", @utf8.encode(text)))
    }
    partial = true
    let history = @kv.open(forwarded, bucket.name).history("history")
    assert_eq(history.map(entry => entry.value), [b"one", b"two", b"three"])
    ignore(bucket.delete("history"))
    let deleted_history = @kv.open(forwarded, bucket.name).history("history")
    assert_eq(deleted_history.length(), 4)
    assert_eq(deleted_history[3].operation, "DEL")
    let objects = @objects.create(js, bucket.name)
    defer @async.protect_from_cancel(() => objects.destroy())
    for i in 0..<70 {
      ignore(objects.put("item-" + i.to_string(), b""))
    }
    let listed = @objects.open(forwarded, bucket.name).list()
    assert_eq(listed.length(), 70)
    for i in 0..<70 {
      assert_eq(
        listed.filter(item => item.name == "item-" + i.to_string()).length(),
        1,
      )
    }
    objects.delete("item-69")
    let remaining = @objects.open(forwarded, bucket.name).list()
    assert_eq(remaining.length(), 69)
    assert_true(
      remaining.iter().all(item => item.name != "item-69" && !item.deleted),
    )
    assert_eq(
      @js.integer_field(js.consumers("OBJ_" + bucket.name), "total"),
      0L,
    )
  })
}

///|
async fn object_metadata_cases(js : @js.JetStream) -> Unit {
  let objects = @objects.create(
    js,
    "META_" + js.client.new_inbox().replace_all(old=".", new="_"),
  )
  defer @async.protect_from_cancel(() => objects.destroy())
  let bytes = Bytes::makei(4096, i => (i % 251).to_byte())
  let original = objects.put("original", bytes, chunk_size=512)
  ignore(objects.put("clock", b"clock"))
  let clock = objects.get_info("clock")
  guard clock.raw is Object(clock_fields) else {
    raise @js.Invalid("clock metadata")
  }
  clock_fields["mtime"] = "1900-01-01T00:00:00Z"
  let clock_watch = objects.watch()
  ignore(
    js.publish(
      "$O." + objects.name + ".M.Y2xvY2s=",
      @utf8.encode(Json::object(clock_fields).stringify()),
      headers=@wire.Headers::new(entries=[("Nats-Rollup", "sub")]),
    ),
  )
  assert_true(
    @js.text_field(clock_watch.next().raw, "mtime") != "1900-01-01T00:00:00Z",
  )
  clock_watch.close()
  let stored = js.get_message(
    "OBJ_" + objects.name,
    "$O." + objects.name + ".M.Y2xvY2s=",
  )
  guard stored is { "message": { "time": String(server_time), .. }, .. } else {
    raise @js.Invalid("server time")
  }
  assert_eq(@js.text_field(objects.get_info("clock").raw, "mtime"), server_time)
  assert_true(
    objects
    .list()
    .iter()
    .any(item => {
      item.name == "clock" &&
      @js.text_field(item.raw, "mtime") != "1900-01-01T00:00:00Z"
    }),
  )
  let renamed = objects.update_metadata(
    "original",
    "renamed",
    new_name="renamed",
    metadata={ "kind": "file" },
    headers=@wire.Headers::new(entries=[("Tag", "one"), ("Tag", "two")]),
  )
  assert_eq(renamed.nuid, original.nuid)
  assert_eq(renamed.digest, original.digest)
  assert_eq(objects.get("renamed"), bytes)
  assert_true(renamed.raw is { "headers": { "Tag": ["one", "two"], .. }, .. })
  assert_true(
    try {
      ignore(objects.get_info("original"))
      false
    } catch {
      @js.Api(404, _, _) => true
      error => raise error
    },
  )
  ignore(objects.put("occupied", b"keep"))
  assert_true(
    try {
      ignore(objects.update_metadata("renamed", "bad", new_name="occupied"))
      false
    } catch {
      @js.Invalid(_) => true
      error => raise error
    },
  )
  assert_eq(objects.get("occupied"), b"keep")
  objects.delete("occupied")
  ignore(objects.update_metadata("renamed", "reused name", new_name="occupied"))
  assert_eq(objects.get("occupied"), bytes)
  ignore(objects.add_link("alias", objects.name, "occupied"))
  ignore(
    objects.update_metadata("alias", "link metadata", new_name="new-alias"),
  )
  assert_eq(objects.get("new-alias"), bytes)
  assert_true(
    try {
      ignore(
        objects.update_metadata("occupied", "bad", metadata={ "value": 1 }),
      )
      false
    } catch {
      @js.Invalid(_) => true
      error => raise error
    },
  )
  guard objects.status() is { "state": before_state, .. } else {
    raise @js.Invalid("object stream state")
  }
  let before = @js.integer_field(before_state, "messages")
  let mut calls = 0
  assert_true(
    try {
      ignore(
        objects.put_stream("occupied", () => {
          calls += 1
          if calls == 1 {
            Some(b"partial upload")
          } else {
            raise @js.Invalid("source failed")
          }
        }),
      )
      false
    } catch {
      @js.Invalid("source failed") => true
      error => raise error
    },
  )
  guard objects.status() is { "state": after_state, .. } else {
    raise @js.Invalid("object stream state")
  }
  assert_eq(@js.integer_field(after_state, "messages"), before)
  assert_eq(objects.get("occupied"), bytes)
  assert_true(
    try {
      ignore(objects.get("occupied", max_bytes=10))
      false
    } catch {
      @js.Invalid("object memory limit exceeded") => true
      error => raise error
    },
  )
  assert_true(
    try {
      ignore(objects.get_to("occupied", _ => raise @js.Invalid("sink failed")))
      false
    } catch {
      @js.Invalid("sink failed") => true
      error => raise error
    },
  )
  assert_eq(@js.integer_field(js.consumers("OBJ_" + objects.name), "total"), 0L)
  objects.delete("occupied")
  assert_true(
    try {
      ignore(objects.update_metadata("occupied", "deleted"))
      false
    } catch {
      @js.Invalid(_) => true
      error => raise error
    },
  )
}

///|
async fn micro_stop_case(c : @client.Client) -> Unit {
  let mut started = false
  let mut release = false
  let metadata : Map[String, Json] = { "role": "original" }
  let endpoint = @micro.Endpoint::new(
    "slow",
    "scope.slow",
    _ => {
      started = true
      while !release {
        @async.sleep(1)
      }
      @micro.Response::ok(b"done")
    },
    metadata=Json::object(metadata),
  )
  @async.with_task_group(group => {
    @micro.with_service(
      c,
      "Scope",
      "1.0.0-rc.1+build.007",
      [endpoint],
      metadata=Json::object(metadata),
      description="scope audit",
      service => {
        metadata["role"] = "mutated"
        guard service.info() is { "metadata": Object(returned), .. } else {
          raise @js.Invalid("service metadata")
        }
        returned["role"] = "changed through response"
        assert_true(
          service.info()
          is {
            "description": "scope audit",
            "metadata": { "role": "original", .. },
            "endpoints": [{ "metadata": { "role": "original", .. }, .. }],
            ..
          },
        )
        group.spawn_bg(() => {
          assert_eq(c.request("scope.slow", b"first").payload, b"done")
        })
        while !started {
          @async.sleep(1)
        }
        service.stop()
        @async.sleep(30)
        c.flush()
        assert_true(
          try {
            ignore(c.request("scope.slow", b"late", timeout_ms=100))
            false
          } catch {
            @client.NoResponders => true
            error => raise error
          },
        )
        release = true
      },
    )
  })
  c.flush()
  let mut deliveries = 0
  let broadcast = @micro.Endpoint::new(
    "broadcast",
    "scope.broadcast",
    _ => {
      deliveries += 1
      @micro.Response::ok(b"ok")
    },
    queue="",
  )
  @micro.with_service(c, "BroadcastOne", "1.0.0", [broadcast], _ => {
    @micro.with_service(c, "BroadcastTwo", "1.0.0", [broadcast], _ => {
      c.publish("scope.broadcast", b"fanout")
      c.flush()
      @async.with_timeout(1000, () => {
        while deliveries != 2 {
          @async.sleep(1)
        }
      })
    })
  })
}

///|
async fn pagination_case(c : @client.Client) -> Unit {
  let proxy = c.subscribe("$JS.SCOPE_PAGES.API.>")
  c.flush()
  defer @async.protect_from_cancel(() => c.unsubscribe(proxy))
  @async.with_task_group(group => {
    group.spawn_bg(no_wait=true, () => {
      while true {
        let request = proxy.next()
        let offset = @js.integer_field(
          @js.decode_json(request.payload),
          "offset",
        )
        let field = if request.subject.contains("STREAM.LIST") {
          "streams"
        } else {
          "consumers"
        }
        let data : Map[String, Json] = { "total": 3 }
        data[field] = if offset == 0L {
          [{ "name": "one" }, { "name": "two" }]
        } else {
          [{ "name": "three" }]
        }
        c.reply(request, @utf8.encode(Json::object(data).stringify()))
      }
    })
    let js = @js.JetStream::new(c, domain="SCOPE_PAGES")
    assert_eq(js.all_streams().length(), 3)
    assert_eq(js.all_consumers("stream").length(), 3)
  })
}
