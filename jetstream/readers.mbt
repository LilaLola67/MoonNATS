///|
pub struct PushReader {
  consumer : Consumer
  priv subscription : @client.Subscription
  priv lock : @async.Mutex
  priv heartbeat_ms : Int32
  priv mut closed : Bool
  priv mut cleaned : Bool
}

///|
pub async fn JetStream::push_consumer(
  self : JetStream,
  stream : String,
  name : String,
  filter~ : String = ">",
  heartbeat_ms~ : Int32 = 1000,
  ack_policy~ : AckPolicy = Explicit,
  deliver_policy~ : String = "all",
) -> PushReader {
  guard heartbeat_ms >= 100 && heartbeat_ms <= 60000 else {
    raise Invalid("heartbeat interval")
  }
  let subject = self.client.new_inbox()
  let subscription = self.client.subscribe(subject)
  errdefer @async.protect_from_cancel(() => {
    self.client.unsubscribe(subscription) catch {
      _ => ()
    }
  })
  let config = ConsumerConfig::new(filter~, ack_policy~).to_json()
  guard config is Object(m) else { raise Invalid("push config") }
  guard ["all", "new", "last_per_subject"].contains(deliver_policy) else {
    raise Invalid("push delivery policy")
  }
  m["deliver_policy"] = Json(deliver_policy)
  m["deliver_subject"] = Json(subject)
  m["flow_control"] = true
  m["idle_heartbeat"] = integer(heartbeat_ms.to_int64() * 1000000L)
  m["inactive_threshold"] = integer(300000000000L)
  let candidate = self.consumer(stream, name)
  errdefer @async.protect_from_cancel(() => {
    let state = Some(candidate.info()) catch { _ => None }
    if state
      is Some({ "config": { "deliver_subject": String(actual), .. }, .. }) &&
      actual == subject {
      candidate.delete() catch {
        _ => ()
      }
    }
  })
  let consumer = self.create_consumer_config(stream, name, Json::object(m))
  {
    consumer,
    subscription,
    lock: @async.Mutex(),
    heartbeat_ms,
    closed: false,
    cleaned: false,
  }
}

///|
pub async fn PushReader::next(
  self : PushReader,
  timeout_ms~ : Int32 = 5000,
) -> @client.Received {
  guard !self.closed && timeout_ms > 0 else {
    raise Invalid("push reader closed or invalid timeout")
  }
  @async.with_timeout(timeout_ms, () => {
    self.lock.acquire()
    defer self.lock.release()
    guard !self.closed else { raise Invalid("push reader closed") }
    while true {
      let msg = {
        errdefer (if self.closed { raise Invalid("push reader closed") })
        self.subscription.next(timeout_ms=self.heartbeat_ms * 3)
      }
      guard !self.closed else { raise Invalid("push reader closed") }
      match msg.headers.status {
        Some(100) => {
          if msg.reply_to is Some(reply) {
            self.consumer.js.client.publish(reply, b"")
          }
          if msg.headers.get("Nats-Consumer-Stalled") is Some(reply) {
            self.consumer.js.client.publish(reply, b"")
          }
        }
        Some(code) => raise Status(code, msg.headers.description)
        None => return msg
      }
    }
    raise Invalid("unreachable")
  })
}

///|
pub async fn PushReader::close(self : PushReader) -> Unit {
  self.closed = true
  @async.protect_from_cancel(() => {
    self.consumer.js.client.unsubscribe(self.subscription) catch {
      _ => ()
    }
    self.lock.acquire()
    defer self.lock.release()
    if !self.cleaned {
      self.consumer.delete() catch {
        Api(404, _, _) => ()
        error => raise error
      }
      self.cleaned = true
    }
  })
}

///|
pub struct OrderedReader {
  priv js : JetStream
  priv stream : String
  priv filter : String
  priv mut consumer : Consumer
  priv mut last_stream : Int64
  priv mut delivered : Int64
  priv mut generation : Int64
  priv mut closed : Bool
  priv mut cleaned : Bool
  priv lock : @async.Mutex
}

///|
async fn JetStream::ordered_at(
  self : JetStream,
  stream : String,
  filter : String,
  sequence : Int64,
  name? : String,
) -> Consumer {
  let name = name.unwrap_or_else(() => {
    "MN_" + self.client.new_inbox().replace_all(old=".", new="_")
  })
  let config = ConsumerConfig::new(
    filter~,
    ack_policy=NoAck,
    start_sequence=sequence,
  ).to_json()
  guard config is Object(m) else { raise Invalid("ordered config") }
  m["inactive_threshold"] = integer(300000000000L)
  errdefer @async.protect_from_cancel(() => {
    self.consumer(stream, name).delete() catch {
      _ => ()
    }
  })
  self.create_consumer_config(stream, name, Json::object(m))
}

///|
pub async fn JetStream::ordered_consumer(
  self : JetStream,
  stream : String,
  filter~ : String = ">",
  start_sequence~ : Int64 = 1L,
) -> OrderedReader {
  let consumer = self.ordered_at(stream, filter, start_sequence)
  {
    js: self,
    stream,
    filter,
    consumer,
    last_stream: start_sequence - 1L,
    delivered: 0L,
    generation: self.client.statistics().reconnects,
    closed: false,
    cleaned: false,
    lock: @async.Mutex(),
  }
}

///|
async fn OrderedReader::reset(self : OrderedReader) -> Unit {
  guard !self.closed else { raise Invalid("ordered reader closed") }
  self.consumer.delete() catch {
    Api(404, _, _) => ()
    error => raise error
  }
  guard !self.closed else { raise Invalid("ordered reader closed") }
  let name = "MN_" + self.js.client.new_inbox().replace_all(old=".", new="_")
  // Keep the candidate handle even if CREATE has an unknown network outcome.
  self.consumer = { js: self.js, stream: self.stream, name, }
  self.consumer = self.js.ordered_at(
    self.stream,
    self.filter,
    self.last_stream + 1L,
    name~,
  )
  self.delivered = 0L
  self.generation = self.js.client.statistics().reconnects
}

///|
/// Ordered reads recover gaps from the last delivered stream sequence.
/// They are for replay/inspection, not acknowledged work distribution.
pub async fn OrderedReader::next(
  self : OrderedReader,
  timeout_ms~ : Int32 = 5000,
) -> @client.Received {
  guard !self.closed && timeout_ms > 0 else {
    raise Invalid("ordered reader closed or invalid timeout")
  }
  @async.with_timeout(timeout_ms, () => {
    self.lock.acquire()
    defer self.lock.release()
    let mut reset_needed = false
    while true {
      guard !self.closed else { raise Invalid("ordered reader closed") }
      let batch = try {
        if reset_needed ||
          self.generation != self.js.client.statistics().reconnects {
          self.reset()
          reset_needed = false
        }
        guard !self.closed else { raise Invalid("ordered reader closed") }
        self.consumer.fetch(expires_ms=250)
      } catch {
        @client.Disconnected
        | @client.NoResponders
        | Api(404, _, _)
        | Api(503, _, _)
        | Status(404, _)
        | Status(409, _)
        | Status(503, _) => {
          reset_needed = true
          guard !self.closed else { raise Invalid("ordered reader closed") }
          @async.sleep(10)
          continue
        }
        e => raise e
      }
      guard !self.closed else { raise Invalid("ordered reader closed") }
      if batch.is_empty() {
        continue
      }
      let msg = batch[0]
      let meta = metadata(msg)
      if meta.consumer_sequence != self.delivered + 1L ||
        meta.stream_sequence <= self.last_stream {
        reset_needed = true
        continue
      }
      self.delivered = meta.consumer_sequence
      self.last_stream = meta.stream_sequence
      return msg
    }
    raise Invalid("unreachable")
  })
}

///|
pub fn OrderedReader::sequence(self : OrderedReader) -> Int64 {
  self.last_stream
}

///|
pub async fn OrderedReader::close(self : OrderedReader) -> Unit {
  self.closed = true
  // Join the active read or reset before deleting its final Consumer.
  // Retrying close must retry cleanup if the previous delete failed.
  @async.protect_from_cancel(() => {
    self.lock.acquire()
    defer self.lock.release()
    if !self.cleaned {
      self.consumer.delete() catch {
        Api(404, _, _) => ()
        error => raise error
      }
      self.cleaned = true
    }
  })
}
