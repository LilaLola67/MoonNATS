///|
pub struct Bucket {
  js : @js.JetStream
  name : String
}

///|
pub(all) struct ObjectInfo {
  name : String
  bucket : String
  nuid : String
  size : Int64
  chunks : Int32
  digest : String
  deleted : Bool
  raw : Json
}

///|
fn url64(bytes : Bytes) -> String {
  @base64.encode(bytes)
  .replace_all(old="+", new="-")
  .replace_all(old="/", new="_")
}

///|
fn meta_subject(
  bucket : String,
  name : String,
) -> String raise @js.JetStreamError {
  guard !name.is_empty() && name.length() <= 1024 && !name.contains("\u0000") else {
    raise @js.Invalid("object name")
  }
  "$O." + bucket + ".M." + url64(@utf8.encode(name))
}

///|
fn info(j : Json) -> ObjectInfo raise {
  let chunks = @js.integer_field(j, "chunks")
  guard chunks >= 0L && chunks <= 10000000L else {
    raise @js.Invalid("chunk count limit")
  }
  @js.validate_name(@js.text_field(j, "nuid"))
  {
    name: @js.text_field(j, "name"),
    bucket: @js.text_field(j, "bucket"),
    nuid: @js.text_field(j, "nuid"),
    size: @js.integer_field(j, "size"),
    chunks: chunks.to_int(),
    digest: match j {
      { "digest": String(d), .. } => d
      _ => ""
    },
    deleted: j is { "deleted": True, .. },
    raw: j,
  }
}

///|
fn timed_info(j : Json, modified : String) -> ObjectInfo raise {
  guard j is Object(fields) else { raise @js.Invalid("object metadata") }
  let updated = fields.copy()
  updated["mtime"] = Json(modified)
  info(Json::object(updated))
}

///|
fn message_info(message : @client.Received) -> ObjectInfo raise {
  let timestamp = @js.metadata(message).timestamp_ns
  let modified = @time.unix(
      timestamp / 1000000000L,
      nanosecond=(timestamp % 1000000000L).to_int(),
    )
    .to_plain_date_time()
    .to_string() +
    "Z"
  timed_info(@js.decode_json(message.payload), modified)
}

///|
pub async fn create(
  js : @js.JetStream,
  name : String,
  max_bytes~ : Int64 = -1L,
) -> Bucket {
  @js.validate_name(name)
  ignore(
    js.create_stream_config("OBJ_" + name, {
      "subjects": Json(["$O." + name + ".C.>", "$O." + name + ".M.>"]),
      "storage": "file",
      "discard": "new",
      "allow_rollup_hdrs": true,
      "allow_direct": true,
      "max_bytes": @js.integer(max_bytes),
    }),
  )
  { js, name, }
}

///|
pub fn open(
  js : @js.JetStream,
  name : String,
) -> Bucket raise @js.JetStreamError {
  @js.validate_name(name)
  { js, name, }
}

///|
pub async fn Bucket::get_info(self : Bucket, name : String) -> ObjectInfo {
  let j = self.js.get_message("OBJ_" + self.name, meta_subject(self.name, name))
  guard j
    is { "message": { "data": String(data), "time": String(modified), .. }, .. } else {
    raise @js.Invalid("object metadata")
  }
  let result = timed_info(@js.decode_json(@base64.decode(data)), modified)
  guard result.bucket == self.name && result.name == name else {
    raise @js.Invalid("object identity mismatch")
  }
  result
}

///|
pub async fn Bucket::put_stream(
  self : Bucket,
  name : String,
  next : async () -> Bytes?,
  chunk_size~ : Int32 = 131072,
  description~ : String = "",
) -> ObjectInfo {
  let meta = meta_subject(self.name, name)
  guard chunk_size > 0 && chunk_size <= 1048576 else {
    raise @js.Invalid("chunk size")
  }
  let old = try self.get_info(name) catch {
    @js.Api(404, _, _) => None
    e => raise e
  } noraise {
    v => Some(v)
  }
  let id = self.js.client.new_inbox().replace_all(old=".", new="_")
  let chunk_subject = "$O." + self.name + ".C." + id
  let mut retain_chunks = false
  let mut staged_chunks = false
  errdefer @async.protect_from_cancel(() => {
    if retain_chunks || !staged_chunks {
      return
    }
    self.js.purge_stream("OBJ_" + self.name, filter=chunk_subject) catch {
      error => raise UploadCleanupFailed(self.name, id, error)
    }
  })
  let hash = @crypto.SHA256::new()
  let mut size = 0L
  let mut chunks = 0
  while next() is Some(bytes) {
    let mut offset = 0
    while offset < bytes.length() {
      let end = (offset + chunk_size).min(bytes.length())
      let chunk = bytes[offset:end].to_owned()
      let previously_staged = staged_chunks
      staged_chunks = true
      try self.js.publish(chunk_subject, chunk) catch {
        @js.Api(_, _, _) | @client.InvalidOption(_) as error => {
          staged_chunks = previously_staged
          raise error
        }
        error => raise error
      } noraise {
        _ => ()
      }
      hash.update(chunk)
      size += chunk.length().to_int64()
      chunks += 1
      offset = end
    }
  }
  let digest = "SHA-256=" + url64(Bytes::from_array(hash.finalize()[:]))
  let modified = @time.unix(@env.now().reinterpret_as_int64() / 1000L)
    .to_plain_date_time()
    .to_string() +
    "Z"
  let j : Json = {
    "name": Json(name),
    "description": Json(description),
    "bucket": Json(self.name),
    "nuid": Json(id),
    "size": @js.integer(size),
    "chunks": Json(chunks),
    "digest": Json(digest),
    "mtime": Json(modified),
    "options": { "max_chunk_size": Json(chunk_size) },
  }
  // Settle the bounded metadata request even if the caller cancels. A lost
  // reply does not prove rejection: only a matching NUID confirms this commit.
  @async.protect_from_cancel(() => {
    retain_chunks = true
    try
      self.js.publish(
        meta,
        @utf8.encode(j.stringify()),
        headers=@wire.Headers::new(entries=[("Nats-Rollup", "sub")]),
      )
    catch {
      @js.Api(_, _, _) | @client.InvalidOption(_) as error => {
        retain_chunks = false
        raise error
      }
      cause => {
        let confirmed = try {
          let current = self.get_info(name)
          !current.deleted &&
          current.nuid == id &&
          current.digest == digest &&
          current.size == size &&
          current.chunks == chunks
        } catch {
          _ => false
        }
        guard confirmed else {
          // Even a 404 can race an in-flight commit. Keep both generations
          // until the result can be established, rather than corrupting one.
          raise UploadOutcomeUnknown(self.name, name, id, cause)
        }
      }
    } noraise {
      _ => ()
    }
    if old is Some(previous) {
      self.js.purge_stream(
        "OBJ_" + self.name,
        filter="$O." + self.name + ".C." + previous.nuid,
      )
    }
  })
  info(j)
}

///|
pub async fn Bucket::put(
  self : Bucket,
  name : String,
  bytes : Bytes,
  chunk_size~ : Int32 = 131072,
) -> ObjectInfo {
  let mut sent = false
  self.put_stream(
    name,
    () => {
      if sent {
        None
      } else {
        sent = true
        Some(bytes)
      }
    },
    chunk_size~,
  )
}

///|
pub async fn Bucket::get_to(
  self : Bucket,
  name : String,
  sink : async (Bytes) -> Unit,
) -> ObjectInfo {
  self.get_to_depth(name, sink, 0)
}

///|
async fn Bucket::get_to_depth(
  self : Bucket,
  name : String,
  sink : async (Bytes) -> Unit,
  depth : Int32,
) -> ObjectInfo {
  guard depth < 16 else {
    raise @js.Invalid("object link cycle or depth limit")
  }
  let info = self.get_info(name)
  if !info.deleted && info.raw is { "options": { "link": link, .. }, .. } {
    let bucket = open(self.js, @js.text_field(link, "bucket"))
    let target = @js.text_field(link, "name")
    return bucket.get_to_depth(target, sink, depth + 1)
  }
  guard !info.deleted else { raise @js.Invalid("object deleted") }
  guard info.size >= 0L && info.chunks >= 0 && info.chunks <= 10000000 else {
    raise @js.Invalid("object limits")
  }
  let hash = @crypto.SHA256::new()
  let mut size = 0L
  let mut received = 0
  if info.chunks > 0 {
    let consumer_name = "MN_" +
      self.js.client.new_inbox().replace_all(old=".", new="_")
    let c = self.js.create_consumer_config("OBJ_" + self.name, consumer_name, {
      "ack_policy": "none",
      "deliver_policy": "all",
      "filter_subject": Json("$O." + self.name + ".C." + info.nuid),
    })
    defer @async.protect_from_cancel(() => c.delete() catch { _ => () })
    while received < info.chunks {
      let messages = c.fetch(batch=(info.chunks - received).min(64))
      guard !messages.is_empty() else {
        raise @js.Invalid("missing object chunks")
      }
      for msg in messages {
        hash.update(msg.payload)
        size += msg.payload.length().to_int64()
        received += 1
        guard size <= info.size else {
          raise @js.Invalid("object size exceeded")
        }
        sink(msg.payload)
      }
    }
  }
  let digest = "SHA-256=" + url64(Bytes::from_array(hash.finalize()[:]))
  guard size == info.size && digest == info.digest else {
    raise @js.Invalid("object integrity mismatch")
  }
  info
}

///|
pub async fn Bucket::get(
  self : Bucket,
  name : String,
  max_bytes~ : Int32 = 67108864,
) -> Bytes {
  guard max_bytes >= 0 else { raise @js.Invalid("object memory limit") }
  let out : Array[Byte] = []
  ignore(
    self.get_to(name, bytes => {
      guard bytes.length() <= max_bytes - out.length() else {
        raise @js.Invalid("object memory limit exceeded")
      }
      for byte in bytes {
        out.push(byte)
      }
    }),
  )
  Bytes::from_array(out)
}

///|
pub async fn Bucket::delete(self : Bucket, name : String) -> Unit {
  let old = self.get_info(name)
  guard old.raw is Object(m) else { raise @js.Invalid("metadata") }
  let deleted = m.copy()
  deleted["deleted"] = true
  deleted["size"] = 0
  deleted["chunks"] = 0
  deleted["digest"] = Json("")
  ignore(
    self.js.publish(
      meta_subject(self.name, name),
      @utf8.encode(Json::object(deleted).stringify()),
      headers=@wire.Headers::new(entries=[("Nats-Rollup", "sub")]),
    ),
  )
  self.js.purge_stream(
    "OBJ_" + self.name,
    filter="$O." + self.name + ".C." + old.nuid,
  )
}

///|
pub async fn Bucket::list(self : Bucket) -> Array[ObjectInfo] {
  let consumer_name = "MN_" +
    self.js.client.new_inbox().replace_all(old=".", new="_")
  let c = self.js.create_consumer_config("OBJ_" + self.name, consumer_name, {
    "ack_policy": "none",
    "deliver_policy": "last_per_subject",
    "filter_subject": Json("$O." + self.name + ".M.>"),
  })
  defer @async.protect_from_cancel(() => c.delete() catch { _ => () })
  let out = []
  while true {
    let batch = c.fetch(batch=64, expires_ms=200)
    for m in batch {
      let item = message_info(m)
      if !item.deleted {
        out.push(item)
      }
    }
    if batch.is_empty() || @js.metadata(batch[batch.length() - 1]).pending == 0L {
      guard @js.integer_field(c.info(), "num_pending") == 0L else {
        raise @js.Invalid("object list incomplete")
      }
      break
    }
  }
  out
}

///|
pub async fn Bucket::destroy(self : Bucket) -> Unit {
  self.js.delete_stream("OBJ_" + self.name)
}
