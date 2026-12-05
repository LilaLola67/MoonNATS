///|
async fn object_link_lifecycle(js : @js.JetStream) -> Unit {
  let suffix = js.client.new_inbox().replace_all(old=".", new="_")
  let objects = @objects.create(js, "LINKS_" + suffix)
  defer @async.protect_from_cancel(() => objects.destroy())
  let first = @objects.create(js, "FIRST_" + suffix)
  defer @async.protect_from_cancel(() => first.destroy())
  let second = @objects.create(js, "SECOND_" + suffix)
  defer @async.protect_from_cancel(() => second.destroy())
  let first_bytes = Bytes::makei(4096, i => (i % 251).to_byte())
  let second_bytes = Bytes::makei(4097, i => (i % 199).to_byte())
  ignore(first.put("asset", first_bytes, chunk_size=512))
  ignore(second.put("asset", second_bytes, chunk_size=512))
  for kind in ["object", "bucket"] {
    for
      state in [
        "new", "live", "link", "bucket", "deleted-object", "deleted-link", "deleted-bucket",
      ] {
      let name = kind + "-" + state
      match state {
        "live" | "deleted-object" => ignore(objects.put(name, first_bytes))
        "link" | "deleted-link" =>
          ignore(objects.add_link(name, first.name, "asset"))
        "bucket" | "deleted-bucket" =>
          ignore(objects.add_bucket_link(name, first.name))
        _ => ()
      }
      if state.has_prefix("deleted-") {
        objects.delete(name)
        assert_true(objects.get_info(name).deleted)
      }
      if state == "live" {
        let previous = objects.get_info(name)
        let rejected = try {
          if kind == "object" {
            ignore(objects.add_link(name, second.name, "asset"))
          } else {
            ignore(objects.add_bucket_link(name, second.name))
          }
          false
        } catch {
          @js.Invalid("link name already exists") => true
          error => raise error
        }
        assert_true(rejected)
        assert_eq(objects.get_info(name).raw, previous.raw)
        assert_eq(objects.get(name), first_bytes)
      } else {
        let watch = objects.watch()
        defer @async.protect_from_cancel(() => watch.close())
        let result = if kind == "object" {
          objects.add_link(name, second.name, "asset")
        } else {
          objects.add_bucket_link(name, second.name)
        }
        assert_eq(result.name, name)
        assert_true(!result.deleted)
        assert_eq(result.size, 0L)
        assert_eq(result.chunks, 0)
        let event = watch.next()
        assert_eq(event.nuid, result.nuid)
        assert_eq(objects.get_info(name).nuid, result.nuid)
        guard event.raw is { "options": observed, .. } &&
          result.raw is { "options": expected, .. } &&
          objects.get_info(name).raw is { "options": actual, .. } else {
          raise @js.Invalid("link options")
        }
        assert_eq(observed, expected)
        assert_eq(actual, expected)
        if kind == "object" {
          assert_true(
            result.raw
            is {
              "options": {
                "link": { "bucket": String(bucket), "name": "asset", .. },
                ..
              },
              ..
            } &&
            bucket == second.name,
          )
          assert_eq(objects.get(name), second_bytes)
        } else {
          assert_eq(objects.linked_bucket(name).name, second.name)
          assert_eq(objects.linked_bucket(name).get("asset"), second_bytes)
        }
      }
    }
  }
  // A stable release alias can switch versions and switch back without a delete.
  ignore(objects.add_link("object-link", first.name, "asset"))
  assert_eq(objects.get("object-link"), first_bytes)
  ignore(objects.add_link("object-link", second.name, "asset"))
  assert_eq(objects.get("object-link"), second_bytes)
  ignore(first.put("deleted", b"deleted target"))
  first.delete("deleted")
  ignore(first.add_link("alias", second.name, "asset"))
  ignore(first.add_bucket_link("bucket-alias", second.name))
  for target in ["deleted", "alias", "bucket-alias", "missing"] {
    let previous = objects.get_info("object-link")
    let rejected = try {
      ignore(objects.add_link("object-link", first.name, target))
      false
    } catch {
      @js.Invalid("link target must be a live object") if target != "missing" =>
        true
      @js.Api(404, _, _) if target == "missing" => true
      error => raise error
    }
    assert_true(rejected)
    assert_eq(objects.get_info("object-link").raw, previous.raw)
    assert_eq(objects.get("object-link"), second_bytes)
  }
  let listed = objects.list()
  assert_eq(listed.length(), 14)
  for item in listed {
    assert_true(!item.deleted)
    assert_eq(listed.filter(other => other.name == item.name).length(), 1)
  }
  assert_eq(first.get("asset"), first_bytes)
  assert_eq(second.get("asset"), second_bytes)
  objects.seal()
  let before = objects.get_info("object-link")
  let rejected = try {
    ignore(objects.add_link("object-link", first.name, "asset"))
    false
  } catch {
    @js.Api(_, _, _) => true
    error => raise error
  }
  assert_true(rejected)
  assert_eq(objects.get_info("object-link").raw, before.raw)
  assert_eq(objects.get("object-link"), second_bytes)
  println(
    "object links: 14 name-state cases, release retarget/rollback, watches, listing, protected objects, invalid targets and sealed writes PASS",
  )
}
