///|
async fn main {
  let faults = @env.args().contains("--faults")
  @client.with_client(
    @client.Options::new(
      servers=[
        if faults {
          @env.get_env_var("MOONNATS_FAULT_URL").unwrap()
        } else {
          @env.get_env_var("MOONNATS_TEST_URL").unwrap_or(
            "nats://127.0.0.1:14222",
          )
        },
      ],
      heartbeat_ms=0,
      timeout_ms=if faults { 500 } else { 5000 },
    ),
    client => {
      let js = @js.JetStream::new(client)
      if faults {
        upload_faults(js)
      } else {
        upload_capacity(js)
      }
    },
  )
}
