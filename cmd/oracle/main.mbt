///|
async fn main {
  @client.with_client(
    @client.Options::new(servers=["nats://127.0.0.1:14222"], heartbeat_ms=0),
    c => {
      if @env.args().contains("--micro") {
        @micro.with_service(
          c,
          "OracleEcho",
          "1.0.0",
          [
            @micro.Endpoint::new("echo", "oracle.micro.echo", msg => {
              @micro.Response::ok(msg.payload)
            }),
          ],
          _ => {
            let stop = c.subscribe("oracle.micro.stop")
            c.flush()
            @stdio.stderr.text.write("READY\n")
            ignore(stop.next(timeout_ms=10000))
            c.unsubscribe(stop)
          },
        )
        return
      }
      let js = @js.JetStream::new(c)
      if @env.args().contains("--verify") {
        let kv = @kv.open(js, "MN_ORACLE")
        assert_eq(kv.get("python.value").value, b"from-python")
        let objects = @objects.open(js, "MN_ORACLE")
        assert_eq(
          objects.get("python.bin"),
          Bytes::makei(200000, i => (i % 199).to_byte()),
        )
        assert_eq(objects.get("python-empty"), b"")
        assert_eq(objects.get("python-link"), objects.get("python.bin"))
        // Reuse names written by another SDK, including its deletion marker.
        ignore(objects.add_link("python-link", "MN_ORACLE", "moon.bin"))
        assert_eq(objects.get("python-link"), objects.get("moon.bin"))
        assert_true(objects.get_info("python-retired").deleted)
        ignore(objects.add_link("python-retired", "MN_ORACLE", "python.bin"))
        assert_eq(objects.get("python-retired"), objects.get("python.bin"))
        kv.destroy()
        objects.destroy()
        println("oracle: MoonNATS read nats-py KV and Object Store PASS")
      } else {
        for name in ["KV_MN_ORACLE", "OBJ_MN_ORACLE"] {
          js.delete_stream(name) catch {
            _ => ()
          }
        }
        let kv = @kv.create(js, "MN_ORACLE", history=4)
        ignore(kv.put("moon.value", b"from-moonbit"))
        let objects = @objects.create(js, "MN_ORACLE")
        ignore(
          objects.put(
            "moon.bin",
            Bytes::makei(300000, i => (i % 251).to_byte()),
            chunk_size=65536,
          ),
        )
        ignore(objects.put("moon-empty", b""))
        ignore(objects.put("meta-original", b"metadata interop"))
        ignore(
          objects.update_metadata(
            "meta-original",
            "renamed by MoonNATS",
            new_name="meta-renamed",
            metadata={ "role": "interop" },
            headers=@wire.Headers::new(entries=[("Tag", "one"), ("Tag", "two")]),
          ),
        )
        ignore(objects.add_link("moon-link", "MN_ORACLE", "moon.bin"))
        ignore(objects.put("release-v1", b"version-one"))
        ignore(objects.put("release-v2", b"version-two"))
        ignore(objects.add_link("release-current", objects.name, "release-v1"))
        ignore(objects.add_link("release-current", objects.name, "release-v2"))
        ignore(objects.put("release-retired", b"old regular object"))
        objects.delete("release-retired")
        ignore(objects.add_link("release-retired", objects.name, "release-v2"))
        ignore(objects.add_link("release-recycled", objects.name, "release-v1"))
        objects.delete("release-recycled")
        ignore(objects.add_link("release-recycled", objects.name, "release-v2"))
        println("oracle fixtures ready")
      }
    },
  )
}
