package trigger

import "github.com/dwsmith1983/interlock/pkg/types"

// launchRejections are the AWS error codes with which Glue StartJobRun and EMR
// AddJobFlowSteps refuse a launch: the service answered and started nothing.
// Most of them reach the SDK unmodeled, as an error with a code and no fault,
// so the codes are listed instead of read from ErrorFault. Glue's
// OperationTimeoutException is modeled as a client fault but leaves the launch
// in doubt, and EMR sends InternalServerError with HTTP 400, so neither is here.
var launchRejections = map[string]bool{
	"ThrottlingException": true, "Throttling": true, "TooManyRequestsException": true, "RequestLimitExceeded": true,
	"ServiceQuotaExceededException": true, "AccessDeniedException": true, "ValidationException": true, "ValidationError": true,
	"UnrecognizedClientException": true, "ExpiredTokenException": true, "InvalidClientTokenId": true,
	"SignatureDoesNotMatch": true, "RequestExpired": true, "IncompleteSignature": true,
	// Glue StartJobRun
	"ConcurrentRunsExceededException": true, "EntityNotFoundException": true, "InvalidInputException": true,
	"ResourceNumberLimitExceededException": true,
	// EMR
	"InvalidRequestException": true,
}

// launchError classifies the error of a launch call that takes no idempotency
// token. A rejection is returned as is, so the Trigger state's retry sends the
// launch again. Anything else (a timeout, a reset connection, a server error,
// a response that does not parse) can follow a launch the service accepted,
// so it becomes a *JobFailedError of category types.FailureOutcomeUnknown and
// the launch is not sent again.
func launchError(err error) error {
	if launchRejections[awsErrorCode(err)] {
		return err
	}
	return &JobFailedError{
		Message:  err.Error() + "; the job may have started, so it is not launched again",
		Category: types.FailureOutcomeUnknown,
	}
}
