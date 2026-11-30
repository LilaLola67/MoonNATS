///|
async fn diagnostic(event : String, data : Json) -> Unit {
  @stdio.stderr.text.write(
    (
      { "event": Json(event), "at_ms": @js.integer(@async.now()), "data": data } :
      Json).stringify() +
    "\n",
  )
}

///|
async fn[X] observe(phase : String, action : async () -> X) -> X {
  let start = @async.now()
  diagnostic("operation-start", { "phase": Json(phase) })
  let result = {
    errdefer {
      let cancelled = @async.is_being_cancelled()
      @async.protect_from_cancel(() => {
        diagnostic("operation-error", {
          "phase": Json(phase),
          "elapsed_ms": @js.integer(@async.now() - start),
          "cancelled": Json(cancelled),
        })
      })
    }
    action()
  }
  diagnostic("operation-done", {
    "phase": Json(phase),
    "elapsed_ms": @js.integer(@async.now() - start),
  })
  result
}

///|
async fn[X] deadline(
  phase : String,
  timeout_ms : Int32,
  action : async () -> X,
) -> X {
  let start = @async.now()
  diagnostic("phase-start", {
    "phase": Json(phase),
    "budget_ms": Json(timeout_ms),
  })
  let result = {
    errdefer @async.protect_from_cancel(() => {
      diagnostic("phase-error", {
        "phase": Json(phase),
        "budget_ms": Json(timeout_ms),
        "elapsed_ms": @js.integer(@async.now() - start),
      })
    })
    @async.with_timeout(timeout_ms, action)
  }
  diagnostic("phase-done", {
    "phase": Json(phase),
    "elapsed_ms": @js.integer(@async.now() - start),
  })
  result
}
