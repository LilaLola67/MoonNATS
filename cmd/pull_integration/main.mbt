///|
let stream = "MN_PULL_ORDER"

///|
let subject = "moon.pull.order"

///|
async fn check_messages(
  client : @client.Client,
  messages : Array[@client.Received],
  start : Int32,
  count : Int32,
) -> Unit {
  assert_eq(messages.length(), count)
  for i, message in messages {
    assert_eq(message.payload, Bytes::make(512, (start + i).to_byte()))
    @js.acknowledge(client, message, sync=true)
  }
}

///|
async fn main {
  @client.with_client(
    @client.Options::new(
      servers=[@env.get_env_var("MOONNATS_FAULT_URL").unwrap()],
      heartbeat_ms=0,
    ),
    client => {
      let js = @js.JetStream::new(client)
      ignore(
        js.add_stream(
          stream,
          @js.StreamConfig::new([subject], storage=@js.Memory),
        ),
      )
      for i in 0..<3 {
        ignore(js.publish(subject, Bytes::make(512, i.to_byte())))
      }
      for name in ["complete", "expired", "bytes"] {
        let consumer = js.add_consumer(
          stream,
          name,
          @js.ConsumerConfig::new(filter=subject, ack_wait_ms=30000),
        )
        if name == "complete" {
          check_messages(
            client,
            consumer.fetch(batch=3, expires_ms=100, max_bytes=4096),
            0,
            3,
          )
        } else if name == "expired" {
          check_messages(
            client,
            consumer.fetch(batch=4, expires_ms=100, max_bytes=4096),
            0,
            3,
          )
        } else {
          check_messages(
            client,
            consumer.fetch(batch=4, expires_ms=100, max_bytes=900),
            0,
            1,
          )
          check_messages(
            client,
            consumer.fetch(batch=4, expires_ms=100, max_bytes=4096),
            1,
            2,
          )
        }
      }
      let worker = js.add_consumer(
        stream,
        "managed",
        @js.ConsumerConfig::new(filter=subject, ack_wait_ms=30000),
      )
      let control = @js.WorkControl::new()
      let seen = FixedArray::make(3, false)
      let mut count = 0
      @async.with_timeout(4000, () => {
        worker.consume_reliably(
          control,
          concurrency=2,
          prefetch=4,
          prefetch_bytes=4096,
          poll_ms=100,
          (message, meta) => {
            let i = meta.stream_sequence.to_int() - 1
            assert_true(i >= 0 && i < 3 && !seen[i])
            assert_eq(message.payload, Bytes::make(512, i.to_byte()))
            seen[i] = true
            count += 1
            if count == 3 {
              control.stop()
            }
            @js.Confirm
          },
        )
      })
      assert_eq(count, 3)
      assert_eq(control.completed(), 3L)
      assert_eq(control.uncertain(), 0L)
      let missing = js.add_consumer(
        stream,
        "missing",
        @js.ConsumerConfig::new(filter=subject, ack_wait_ms=30000),
      )
      let timed_out = try
        missing.fetch(batch=3, expires_ms=100, max_bytes=4096)
      catch {
        @async.TimeoutError => true
        error => raise error
      } noraise {
        _ => false
      }
      assert_true(timed_out)
      assert_eq(client.statistics().subscriptions, 0)
      println(
        "Pull ordering: early completion, expiry, byte limit, managed consumption and missing-delivery timeout PASS",
      )
    },
  )
}
