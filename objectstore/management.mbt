///|
pub async fn Bucket::status(self : Bucket) -> Json {
  self.js.stream_info("OBJ_" + self.name)
}

///|
pub async fn Bucket::seal(self : Bucket) -> Unit {
  let status = self.status()
  guard status is { "config": Object(config), .. } else {
    raise @js.Invalid("bucket configuration")
  }
  let updated = config.copy()
  updated["sealed"] = true
  ignore(self.js.update_stream("OBJ_" + self.name, Json::object(updated)))
}

///|
async fn Bucket::save_info(self : Bucket, raw : Json) -> ObjectInfo {
  guard raw is Object(fields) else { raise @js.Invalid("object metadata") }
  let updated = fields.copy()
  updated["mtime"] = Json(
    @time.unix(@env.now().reinterpret_as_int64() / 1000L)
    .to_plain_date_time()
    .to_string() +
    "Z",
  )
  let data = Json::object(updated)
  let item = info(data)
  ignore(
    self.js.publish(
      meta_subject(self.name, item.name),
      @utf8.encode(data.stringify()),
      headers=@wire.Headers::new(entries=[("Nats-Rollup", "sub")]),
    ),
  )
  item
}

///|
pub async fn Bucket::update_metadata(
  self : Bucket,
  name : String,
  description : String,
  metadata~ : Json = {},
  new_name? : String,
  headers? : @wire.Headers,
) -> ObjectInfo {
  let previous = self.get_info(name)
  guard !previous.deleted &&
    metadata is Object(values) &&
    values.values().all(value => value is String(_)) &&
    previous.raw is Object(fields) else {
    raise @js.Invalid("object metadata update")
  }
  let updated = fields.copy()
  let target_name = new_name.unwrap_or(name)
  ignore(meta_subject(self.name, target_name))
  if target_name != name {
    let occupied = try !self.get_info(target_name).deleted catch {
      @js.Api(404, _, _) => false
      error => raise error
    }
    guard !occupied else { raise @js.Invalid("object name already exists") }
    updated["name"] = Json(target_name)
  }
  if headers is Some(headers) {
    ignore(headers.encode())
    guard headers.status is None else {
      raise @js.Invalid("object headers must not contain a status")
    }
    let values : Map[String, Json] = Map([])
    for (key, _) in headers.entries {
      values[key] = Json(headers.get_all(key))
    }
    updated["headers"] = Json::object(values)
  }
  updated["description"] = Json(description)
  updated["metadata"] = metadata
  let result = self.save_info(Json::object(updated))
  if target_name != name {
    self.js.purge_stream(
      "OBJ_" + self.name,
      filter=meta_subject(self.name, name),
    )
  }
  result
}

///|
async fn Bucket::link(
  self : Bucket,
  name : String,
  bucket : String,
  target : String?,
) -> ObjectInfo {
  @js.validate_name(bucket)
  ignore(meta_subject(self.name, name))
  let conflicts = try {
    let previous = self.get_info(name)
    // Links can be replaced, and a deletion marker releases the name.
    // A live regular object must retain its metadata and chunks.
    !previous.deleted &&
    !(previous.raw is { "options": { "link": Object(_), .. }, .. })
  } catch {
    @js.Api(404, _, _) => false
    e => raise e
  }
  guard !conflicts else { raise @js.Invalid("link name already exists") }
  let link : Map[String, Json] = { "bucket": Json(bucket) }
  if target is Some(value) {
    link["name"] = Json(value)
  }
  self.save_info({
    "name": Json(name),
    "bucket": Json(self.name),
    "nuid": Json(self.js.client.new_inbox().replace_all(old=".", new="_")),
    "size": 0,
    "chunks": 0,
    "digest": "",
    "mtime": Json(
      @time.unix(@env.now().reinterpret_as_int64() / 1000L)
      .to_plain_date_time()
      .to_string() +
      "Z",
    ),
    "options": { "link": Json::object(link) },
  })
}

///|
pub async fn Bucket::add_link(
  self : Bucket,
  name : String,
  target_bucket : String,
  target_name : String,
) -> ObjectInfo {
  let bucket = open(self.js, target_bucket)
  let target = bucket.get_info(target_name)
  guard !target.deleted && !(target.raw is { "options": { "link": _, .. }, .. }) else {
    raise @js.Invalid("link target must be a live object")
  }
  self.link(name, target_bucket, Some(target_name))
}

///|
pub async fn Bucket::add_bucket_link(
  self : Bucket,
  name : String,
  target_bucket : String,
) -> ObjectInfo {
  ignore(open(self.js, target_bucket).status())
  self.link(name, target_bucket, None)
}

///|
pub async fn Bucket::linked_bucket(self : Bucket, name : String) -> Bucket {
  let item = self.get_info(name)
  guard !item.deleted &&
    item.raw is { "options": { "link": Object(link), .. }, .. } &&
    link.get("name") is None else {
    raise @js.Invalid("not a bucket link")
  }
  open(self.js, @js.text_field(Json::object(link), "bucket"))
}

///|
pub struct Watch {
  priv reader : @js.PushReader
}

///|
pub async fn Bucket::watch(self : Bucket, updates_only~ : Bool = true) -> Watch {
  let name = "MN_" + self.js.client.new_inbox().replace_all(old=".", new="_")
  let reader = self.js.push_consumer(
    "OBJ_" + self.name,
    name,
    filter="$O." + self.name + ".M.>",
    ack_policy=@js.NoAck,
    deliver_policy=if updates_only { "new" } else { "last_per_subject" },
  )
  { reader, }
}

///|
pub async fn Watch::next(
  self : Watch,
  timeout_ms~ : Int32 = 5000,
) -> ObjectInfo {
  message_info(self.reader.next(timeout_ms~))
}

///|
pub async fn Watch::close(self : Watch) -> Unit {
  self.reader.close()
}
