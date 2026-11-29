# The control stream delivers every write and, of the deletes, only those of
# CONFIG rows and the mapping row, which the stream-router needs to invalidate
# its caches. The joblog stream delivers writes only.

mock_provider "aws" {
  source = "./tests/mocks"
}

variables {
  environment    = "test"
  dist_path      = "tests/fixtures/dist"
  pipelines_path = ""
}

run "stream_filters" {
  command = plan

  assert {
    condition = toset([for f in aws_lambda_event_source_mapping.control_stream.filter_criteria[0].filter : f.pattern]) == toset([
      jsonencode({ eventName = ["INSERT", "MODIFY"] }),
      jsonencode({ eventName = ["REMOVE"], dynamodb = { Keys = { SK = { S = ["CONFIG", "MAPPING"] } } } }),
    ])
    error_message = "The control stream must pass writes, and deletes only for SK CONFIG and MAPPING."
  }

  assert {
    condition = toset([for f in aws_lambda_event_source_mapping.joblog_stream.filter_criteria[0].filter : f.pattern]) == toset([
      jsonencode({ eventName = ["INSERT", "MODIFY"] }),
    ])
    error_message = "The joblog stream must pass writes only."
  }
}
