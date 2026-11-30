///|
let stream_name = "MOON_CLUSTER_JOBS"

///|
let jobs = "moon.cluster.jobs"

///|
let durable = "workers"

///|
let payload_size = 1024

///|
fn count(name : String, fallback : Int32) -> Int32 raise {
  match @env.get_env_var(name) {
    Some(value) => {
      let value = @string.parse_int(value)
      guard value > 0 && value <= 1000000 else {
        raise @js.Invalid("load count")
      }
      value
    }
    None => fallback
  }
}

///|
fn payload(id : Int32) -> Bytes {
  Bytes::makei(payload_size, i => {
    if i < 4 {
      ((id >> ((3 - i) * 8)) & 255).to_byte()
    } else {
      (i % 251).to_byte()
    }
  })
}

///|
fn payload_id(bytes : Bytes) -> Int32 raise {
  guard bytes.length() == payload_size else {
    raise @js.Invalid("load payload length")
  }
  (bytes[0].to_int() << 24) |
  (bytes[1].to_int() << 16) |
  (bytes[2].to_int() << 8) |
  bytes[3].to_int()
}

///|
fn options(url : String) -> @client.Options {
  @client.Options::new(
    servers=[url],
    heartbeat_ms=250,
    reconnect_attempts=40,
    reconnect_delay_ms=25,
    reconnect_jitter_ms=25,
    timeout_ms=4000,
  )
}

///|
async fn core_load(
  sender : @client.Client,
  receiver : @client.Client,
  total : Int32,
) -> Unit {
  let sub = receiver.subscribe("moon.cluster.core", capacity=256)
  defer @async.protect_from_cancel(() => {
    receiver.unsubscribe(sub) catch {
      _ => ()
    }
  })
  receiver.flush()
  // Wait for subscription interest to propagate across the cluster route.
  @async.with_timeout(5000, () => {
    while true {
      sender.publish(sub.subject, b"ready")
      let received = Some(sub.next(timeout_ms=100)) catch {
        @async.TimeoutError => None
        e => raise e
      }
      if received is Some(_) {
        break
      }
    }
  })
  let start = @async.now()
  for base = 0; base < total; {
    let limit = (base + 128).min(total)
    for id in base..<limit {
      sender.publish(sub.subject, payload(id))
    }
    sender.flush()
    for id in base..<limit {
      let mut received = sub.next()
      while received.payload == b"ready" {
        received = sub.next()
      }
      assert_eq(received.payload, payload(id))
    }
    continue limit
  }
  assert_eq(receiver.statistics().slow_consumers, 0L)
  let report : Json = {
    "phase": "core-cross-node",
    "messages": Json(total),
    "payload_bytes": Json(payload_size),
    "elapsed_ms": @js.integer(@async.now() - start),
  }
  println(report.stringify())
}

///|
async fn job_load(
  first : @client.Client,
  second : @client.Client,
  begin : Int32,
  total : Int32,
  phase : String,
) -> Unit {
  let clients = [first, second]
  let controls = [@js.WorkControl::new(), @js.WorkControl::new()]
  let delivered = [0, 0]
  let seen = FixedArray::make(total, false)
  let mut done = 0
  let mut redeliveries = 0
  let mut expected_ack_floor = 0L
  let js = @js.JetStream::new(first)
  let start = @async.now()
  deadline(phase, 120000, () => {
    @async.with_task_group(group => {
      group.spawn_bg(no_wait=true, () => {
        while true {
          diagnostic("load-progress", {
            "phase": Json(phase),
            "unique_processed": Json(done),
            "redeliveries": Json(redeliveries),
            "completed": @js.integer(
              controls[0].completed() + controls[1].completed(),
            ),
            "uncertain": @js.integer(
              controls[0].uncertain() + controls[1].uncertain(),
            ),
          })
          @async.sleep(1000)
        }
      })
      for i in 0..<2 {
        let connection = clients[i]
        let worker = @js.JetStream::new(connection).consumer(
          stream_name, durable,
        )
        group.spawn_bg(() => {
          worker.consume_reliably(
            controls[i],
            concurrency=4,
            prefetch=32,
            prefetch_bytes=65536,
            recovery_timeout_ms=20000,
            (msg, _) => {
              let id = payload_id(msg.payload)
              guard id >= begin && id < begin + total else {
                raise @js.Invalid("unexpected job: " + id.to_string())
              }
              assert_eq(msg.payload, payload(id))
              if seen[id - begin] {
                redeliveries += 1
              } else {
                seen[id - begin] = true
                delivered[i] += 1
                done += 1
              }
              @js.Confirm
            },
          )
        })
      }
      @js.with_publisher(js, max_pending=64, max_bytes=64 * payload_size, publisher => {
        for base = begin; base < begin + total; {
          let limit = (base + 64).min(begin + total)
          let futures = []
          for id in base..<limit {
            futures.push(
              publisher.publish(jobs, payload(id), message_id=id.to_string()),
            )
          }
          for future in futures {
            let ack = future.wait() catch {
              @client.NoResponders =>
                raise @js.Invalid(phase + ": publish had no responder")
              e => raise e
            }
            assert_eq(ack.stream, stream_name)
            assert_true(!ack.duplicate)
          }
          continue limit
        }
      })
      guard js.stream_info(stream_name) is { "state": state, .. } else {
        raise @js.Invalid("stream state")
      }
      expected_ack_floor = @js.integer_field(state, "last_seq")
      while true {
        let status = js.consumer(stream_name, durable).info()
        guard status is { "ack_floor": floor, .. } else {
          raise @js.Invalid("consumer ACK floor")
        }
        if done == total &&
          @js.integer_field(status, "num_pending") == 0L &&
          @js.integer_field(status, "num_ack_pending") == 0L &&
          @js.integer_field(floor, "stream_seq") == expected_ack_floor {
          for control in controls {
            control.stop()
          }
          break
        }
        @async.sleep(25)
      }
    })
  })
  assert_eq(done, total)
  assert_eq(
    controls[0].completed() +
    controls[1].completed() +
    controls[0].uncertain() +
    controls[1].uncertain(),
    (total + redeliveries).to_int64(),
  )
  assert_true(delivered[0] > 0 && delivered[1] > 0)
  let status = js.consumer(stream_name, durable).info()
  assert_eq(@js.integer_field(status, "num_pending"), 0L)
  assert_eq(@js.integer_field(status, "num_ack_pending"), 0L)
  guard status is { "ack_floor": floor, .. } else {
    raise @js.Invalid("ACK floor")
  }
  assert_eq(@js.integer_field(floor, "stream_seq"), expected_ack_floor)
  let report : Json = {
    "phase": Json(phase),
    "messages": Json(total),
    "payload_bytes": Json(payload_size),
    "worker_deliveries": Json(delivered),
    "redeliveries": Json(redeliveries),
    "uncertain_acks": @js.integer(
      controls[0].uncertain() + controls[1].uncertain(),
    ),
    "ack_floor": @js.integer(expected_ack_floor),
    "elapsed_ms": @js.integer(@async.now() - start),
  }
  println(report.stringify())
}

///|
let election_jobs = 24

///|
async fn leader_loss(client : @client.Client) -> Unit {
  let sub = client.subscribe("moon.cluster.recovered")
  client.flush()
  let js = @js.JetStream::new(client)
  let worker = js.consumer(stream_name, durable)
  let control = @js.WorkControl::new()
  let mut first_sequence = 0L
  let mut delivery_count = 0L
  let mut published_before_fault = false
  let mut fault_requested = false
  let mut retry_count = 0
  let seen = FixedArray::make(election_jobs, false)
  let mut received = 0
  let mut published = 0
  let start = @async.now()
  ignore(js.publish(jobs, b"in-flight", message_id="in-flight"))
  deadline("leader-loss", 40000, () => {
    @async.with_task_group(group => {
      group.spawn_bg(no_wait=true, () => {
        while true {
          diagnostic("recovery-progress", {
            "elapsed_ms": @js.integer(@async.now() - start),
            "published": Json(published),
            "received": Json(received),
            "redeliveries": @js.integer(delivery_count),
            "fault_requested": Json(fault_requested),
            "reconnects": @js.integer(client.statistics().reconnects),
            "received_frames": @js.integer(
              client.statistics().received_messages,
            ),
            "subscriptions": Json(client.statistics().subscriptions),
            "active": Json(control.active()),
            "completed": @js.integer(control.completed()),
            "uncertain": @js.integer(control.uncertain()),
            "publish_retries": Json(retry_count),
          })
          @async.sleep(1000)
        }
      })
      group.spawn_bg(() => {
        for i in 0..<election_jobs {
          if i == 1 {
            while !fault_requested {
              @async.sleep(1)
            }
          }
          let id = "election-" + i.to_string()
          // Stream discovery can fail during election before any publish is attempted.
          deadline("election-publish-" + i.to_string(), 18000, () => {
            while true {
              try
                js.publish_reliably(
                  jobs,
                  Bytes::make(1, i.to_byte()),
                  message_id=id,
                  expected_stream=stream_name,
                  timeout_ms=800,
                  attempt_timeout_ms=150,
                )
              catch {
                @client.Disconnected
                | @client.NoResponders
                | @async.TimeoutError
                | @js.PublishDeadlineExceeded
                | @js.PublishOutcomeUnknown(_, _)
                | @js.Api(503, _, _) => {
                  retry_count += 1
                  @async.sleep(25)
                }
                error => raise error
              } noraise {
                _ => break
              }
            }
          })
          published += 1
          if i == 0 {
            published_before_fault = true
          }
          @async.sleep(10)
        }
      })
      observe("leader-loss-worker", () => {
        worker.consume_reliably(
          control,
          concurrency=2,
          recovery_timeout_ms=20000,
          (msg, meta) => {
            if msg.payload == b"in-flight" {
              if first_sequence == 0L {
                first_sequence = meta.stream_sequence
                while !published_before_fault {
                  @async.sleep(1)
                }
                diagnostic("fault-requested", {
                  "stream_sequence": @js.integer(first_sequence),
                })
                @stdio.stderr.text.write("STOP_STREAM_LEADER\n")
                let injected = deadline("harness-fault-injected", 10000, () => {
                  @stdio.stdin.read_until(b"\n", include_delimiter=false)
                })
                assert_eq(injected, Some(b"fault-injected"))
                fault_requested = true
                diagnostic("fault-confirmed", { "published": Json(published) })
                while client.statistics().reconnects == 0L {
                  @async.sleep(10)
                }
                diagnostic("client-reconnected", {
                  "reconnects": @js.integer(client.statistics().reconnects),
                })
                return @js.RetryAfter(50)
              }
              assert_eq(meta.stream_sequence, first_sequence)
              assert_true(meta.deliveries >= 2L)
              delivery_count = meta.deliveries
              diagnostic("in-flight-redelivered", {
                "stream_sequence": @js.integer(meta.stream_sequence),
                "deliveries": @js.integer(delivery_count),
              })
            } else {
              assert_eq(msg.payload.length(), 1)
              let id = msg.payload[0].to_int()
              assert_true(id < election_jobs)
              if !seen[id] {
                seen[id] = true
                received += 1
              }
            }
            if delivery_count > 0L && received == election_jobs {
              control.stop()
            }
            @js.Confirm
          },
        )
      })
    })
  })
  assert_eq(received, election_jobs)
  diagnostic("core-subscription-check-start", {})
  client.publish(sub.subject, b"restored")
  client.flush()
  assert_eq(sub.next().payload, b"restored")
  client.unsubscribe(sub)
  diagnostic("core-subscription-check-done", {})
  let report : Json = {
    "phase": "stream-leader-failover",
    "deliveries": @js.integer(delivery_count),
    "reconnects": @js.integer(client.statistics().reconnects),
    "election_jobs": Json(received),
    "outer_retries": Json(retry_count),
  }
  println(report.stringify())
}

///|
async fn main {
  let args = @env.args()
  if args.contains("--deadline-probe") {
    deadline("diagnostic-probe", 10, () => @async.sleep(100))
    raise @js.Invalid("deadline probe unexpectedly completed")
  }
  let primary = @env.get_env_var("MOONNATS_CLUSTER_PRIMARY").unwrap()
  let peer = @env.get_env_var("MOONNATS_CLUSTER_PEER").unwrap()
  @client.with_client(options(primary), client => {
    let js = @js.JetStream::new(client)
    if args.contains("--crash-worker") || args.contains("--resume-worker") {
      crash_worker(js, args.contains("--resume-worker"))
    } else if args.contains("--prepare") {
      @client.with_client(options(peer), receiver => {
        core_load(client, receiver, count("MOONNATS_CLUSTER_CORE_COUNT", 50000))
      })
      // Routes can be up just before all peers become eligible for JetStream placement.
      @async.with_timeout(20000, () => {
        while true {
          try
            js.add_stream(
              stream_name,
              @js.StreamConfig::new([jobs], replicas=3),
            )
          catch {
            @js.Api(_, 10005, _) => @async.sleep(200)
            e => raise e
          } noraise {
            _ => break
          }
        }
      })
      ignore(
        js.add_consumer(
          stream_name,
          durable,
          @js.ConsumerConfig::new(filter=jobs, ack_wait_ms=2000),
        ),
      )
    } else if args.contains("--after-roll") {
      let worker = js.consumer(stream_name, durable)
      ignore(js.publish(jobs, b"after-roll", message_id="after-roll"))
      let messages = worker.fetch(batch=1, expires_ms=2000)
      assert_eq(messages.length(), 1)
      assert_eq(messages[0].payload, b"after-roll")
      @js.acknowledge(client, messages[0], sync=true)
      println("Consumer leader roll: publish, resume durable and confirm PASS")
    } else {
      @client.with_client(options(peer), other => {
        let total = count("MOONNATS_CLUSTER_JOB_COUNT", 6000)
        job_load(client, other, 0, total, "replicated-load")
        leader_loss(client)
        // Client reconnect can complete before JetStream finishes electing leaders.
        let permission = deadline("harness-resume", 35000, () => {
          @stdio.stdin.read_until(b"\n", include_delimiter=false)
        })
        assert_eq(permission, Some(b"resume"))
        job_load(client, other, total, total, "quorum-load")
      })
    }
  }) catch {
    @js.Status(code, description) => {
      @stdio.stderr.text.write(
        "JetStream status " + code.to_string() + " " + description + "\n",
      )
      raise @js.Status(code, description)
    }
    @js.Api(code, err, description) => {
      @stdio.stderr.text.write(
        "JetStream API " +
        code.to_string() +
        "/" +
        err.to_string() +
        " " +
        description +
        "\n",
      )
      raise @js.Api(code, err, description)
    }
    @js.Invalid(description) => {
      @stdio.stderr.text.write(description + "\n")
      raise @js.Invalid(description)
    }
    e => raise e
  }
}
