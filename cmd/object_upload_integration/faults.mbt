///|
async fn upload_mode(client : @client.Client, mode : String) -> Unit {
  println("object upload phase: " + mode)
  assert_eq(
    client.request("moon.upload.mode", @utf8.encode(mode)).payload,
    b"ok",
  )
}

///|
async fn upload_faults(js : @js.JetStream) -> Unit {
  let bucket = @objects.create(js, "UP_FAULT")
  // Keep the stream until the independent oracle has checked its final state.
  let first = bucket.put("lost", b"old")
  upload_mode(js.client, "lost-meta-ack")
  let second = bucket.put("lost", b"replacement")
  assert_true(second.nuid != first.nuid)
  assert_eq(bucket.get("lost"), b"replacement")
  let (messages, _, _) = upload_state(bucket)
  assert_eq(messages, 2L)
  upload_mode(js.client, "normal")
  let ready = js.client.subscribe("moon.upload.phase")
  defer @async.protect_from_cancel(() => js.client.unsubscribe(ready))
  js.client.flush()
  upload_mode(js.client, "lost-chunk-ack")
  @async.with_task_group(group => {
    let task = group.spawn(() => ignore(bucket.put("cancel-chunk", b"discard")))
    assert_eq(ready.next().payload, b"chunk")
    task.cancel()
    task.wait() catch {
      _ => ()
    }
  })
  upload_mode(js.client, "normal")
  let (messages, _, _) = upload_state(bucket)
  assert_eq(messages, 2L)
  let prior = bucket.put("cancel-meta", b"old")
  upload_mode(js.client, "held-meta-ack")
  @async.with_task_group(group => {
    let task = group.spawn(() => ignore(bucket.put("cancel-meta", b"committed")))
    assert_eq(ready.next().payload, b"metadata")
    task.cancel()
    upload_mode(js.client, "release-meta-ack")
    task.wait() catch {
      _ => ()
    }
  })
  upload_mode(js.client, "normal")
  assert_true(bucket.get_info("cancel-meta").nuid != prior.nuid)
  assert_eq(bucket.get("cancel-meta"), b"committed")
  let (messages, _, _) = upload_state(bucket)
  assert_eq(messages, 4L)
  upload_mode(js.client, "unknown-meta")
  let mut unknown_id = ""
  assert_true(
    try {
      ignore(bucket.put("unknown", b"kept until verified"))
      false
    } catch {
      @objects.UploadOutcomeUnknown(bucket_name, name, id, cause) => {
        assert_eq(bucket_name, bucket.name)
        assert_eq(name, "unknown")
        assert_true(cause is @async.TimeoutError)
        unknown_id = id
        true
      }
      error => raise error
    },
  )
  upload_mode(js.client, "normal")
  assert_eq(bucket.get_info("unknown").nuid, unknown_id)
  assert_eq(bucket.get("unknown"), b"kept until verified")
  upload_mode(js.client, "unknown-404")
  assert_true(
    try {
      ignore(bucket.put("unknown-404", b"404 does not prove rejection"))
      false
    } catch {
      @objects.UploadOutcomeUnknown(_, "unknown-404", _, _) => true
      error => raise error
    },
  )
  upload_mode(js.client, "normal")
  assert_eq(bucket.get("unknown-404"), b"404 does not prove rejection")
  upload_mode(js.client, "fail-purge")
  let mut cleanup_id = ""
  let mut sent = false
  assert_true(
    try {
      ignore(
        bucket.put_stream("cleanup", () => {
          if !sent {
            sent = true
            return Some(b"orphan")
          }
          raise @js.Invalid("source failed")
        }),
      )
      false
    } catch {
      @objects.UploadCleanupFailed(bucket_name, id, cause) => {
        assert_eq(bucket_name, bucket.name)
        assert_true(cause is @js.Api(503, _, _))
        cleanup_id = id
        true
      }
      error => raise error
    },
  )
  upload_mode(js.client, "normal")
  js.purge_stream(
    "OBJ_" + bucket.name,
    filter="$O." + bucket.name + ".C." + cleanup_id,
  )
  let (messages, _, _) = upload_state(bucket)
  assert_eq(messages, 8L)
  println(
    "object upload faults: lost replies, cancellation during chunk/metadata, unresolved outcome and visible cleanup failure PASS",
  )
}
