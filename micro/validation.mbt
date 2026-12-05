///|
fn metadata_copy(value : Json) -> Json {
  match value {
    Object(fields) => Json::object(fields.copy())
    _ => value
  }
}

///|
fn string_metadata(value : Json) -> Json raise {
  guard value is Object(fields) &&
    fields.values().all(item => item is String(_)) else {
    raise @client.InvalidOption("service metadata must contain string values")
  }
  Json::object(fields.copy())
}

///|
fn semver(value : String) -> Bool {
  fn numeric(s : String) -> Bool {
    !s.is_empty() && s.iter().all(c => c >= '0' && c <= '9')
  }
  fn identifier(s : String) -> Bool {
    !s.is_empty() &&
    s
    .iter()
    .all(c => {
      (c >= 'a' && c <= 'z') ||
      (c >= 'A' && c <= 'Z') ||
      (c >= '0' && c <= '9') ||
      c == '-'
    })
  }
  let build = value.split("+").to_array()
  guard build.length() <= 2 else { return false }
  if build.length() == 2 &&
    !build[1].split(".").all(s => identifier(s.to_owned())) {
    return false
  }
  let core = build[0].to_owned()
  let dash = core.find("-")
  let release = match dash {
    Some(i) => core[:i].to_owned()
    None => core
  }
  let parts = release.split(".").to_array()
  guard parts.length() == 3 &&
    parts
    .iter()
    .all(s => numeric(s.to_owned()) && (s.length() == 1 || !s.has_prefix("0"))) else {
    return false
  }
  if dash is Some(i) {
    return core[i + 1:]
      .split(".")
      .all(s => {
        let part = s.to_owned()
        identifier(part) &&
        (!numeric(part) || part.length() == 1 || !part.has_prefix("0"))
      })
  }
  true
}
