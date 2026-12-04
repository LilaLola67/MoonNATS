///|
async fn main {
  @client.with_client(
    @client.Options::new(servers=[
      @env.get_env_var("MOONNATS_URL").unwrap_or("nats://127.0.0.1:4222"),
    ]),
    client => {
      let js = @js.JetStream::new(client)
      let bucket = @objects.create(
        js,
        "RELEASE_" + client.new_inbox().replace_all(old=".", new="_"),
      )
      defer @async.protect_from_cancel(() => bucket.destroy())
      ignore(bucket.put("report-v1.bin", b"version one"))
      ignore(bucket.put("report-v2.bin", b"version two"))
      ignore(bucket.add_link("latest", bucket.name, "report-v1.bin"))
      assert_eq(bucket.get("latest"), b"version one")
      println("latest: " + @utf8.decode(bucket.get("latest")))
      ignore(bucket.add_link("latest", bucket.name, "report-v2.bin"))
      assert_eq(bucket.get("latest"), b"version two")
      println("latest after release: " + @utf8.decode(bucket.get("latest")))
      bucket.delete("latest")
      ignore(bucket.add_link("latest", bucket.name, "report-v1.bin"))
      assert_eq(bucket.get("latest"), b"version one")
      println(
        "latest after delete/recreate: " + @utf8.decode(bucket.get("latest")),
      )
      ignore(bucket.put("retired", b"old object"))
      bucket.delete("retired")
      ignore(bucket.add_link("retired", bucket.name, "report-v2.bin"))
      assert_eq(bucket.get("retired"), b"version two")
      println("reused object name: " + @utf8.decode(bucket.get("retired")))
    },
  )
}
