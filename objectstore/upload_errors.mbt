///|
#derive(Debug)
pub(all) suberror UploadError {
  // Bucket, upload NUID and the failed purge's cause. The upload did not commit.
  UploadCleanupFailed(String, String, Error)
  // Bucket, object name, upload NUID and the original publish error.
  // Neither a failed metadata query nor a 404 proves an in-flight commit lost.
  UploadOutcomeUnknown(String, String, String, Error)
}

///|
pub extend UploadError with @debug.Debug::{to_repr}
