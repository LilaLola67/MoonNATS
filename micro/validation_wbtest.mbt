///|
test "standard semantic versions and immutable string metadata" {
  for
    version in [
      "0.0.0", "1.2.3", "1.2.3-rc.1+build.007", "10.20.30+metadata", "1.0.0-0",
    ] {
    assert_true(semver(version))
  }
  for
    version in [
      "01.2.3", "1.02.3", "1.2", "1.2.3-01", "1.2.3-", "1.2.3+", "1.2.3-a..b", "1.2.3++x",
      "v1.2.3",
    ] {
    assert_true(!semver(version))
  }
  let fields : Map[String, Json] = { "role": "old" }
  let saved = string_metadata(Json::object(fields))
  fields["role"] = "new"
  assert_eq(saved, { "role": "old" })
  assert_true(
    try {
      ignore(string_metadata({ "role": 7 }))
      false
    } catch {
      @client.InvalidOption(_) => true
      error => raise error
    },
  )
}
