package trigger

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/emr"
	emrtypes "github.com/aws/aws-sdk-go-v2/service/emr/types"
	"github.com/aws/aws-sdk-go-v2/service/glue"
	gluetypes "github.com/aws/aws-sdk-go-v2/service/glue/types"

	"github.com/dwsmith1983/interlock/pkg/types"
)

func TestLaunchError(t *testing.T) {
	tests := []struct {
		name        string
		codes       []string // unmodeled errors that carry only a code
		errs        []error
		wantUnknown bool
	}{
		{name: "ClientFaultIsDefinite", codes: []string{"ThrottlingException", "Throttling", "TooManyRequestsException",
			"RequestLimitExceeded", "AccessDeniedException", "ValidationException", "InvalidClientTokenId", "SignatureDoesNotMatch",
			"RequestExpired", "IncompleteSignature", "ServiceQuotaExceededException"},
			errs: []error{&gluetypes.EntityNotFoundException{}, &gluetypes.ConcurrentRunsExceededException{}, &emrtypes.InvalidRequestException{}}},
		{name: "TimeoutIsAmbiguous", wantUnknown: true, errs: []error{context.DeadlineExceeded,
			&gluetypes.OperationTimeoutException{}, errors.New("read tcp: connection reset by peer")}},
		{name: "ServerFaultIsAmbiguous", wantUnknown: true, errs: []error{&gluetypes.InternalServiceException{},
			&emrtypes.InternalServerError{}}, codes: []string{"ServiceUnavailable"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for _, code := range tt.codes {
				tt.errs = append(tt.errs, &codedError{code: code})
			}
			for _, e := range tt.errs {
				wrapped := fmt.Errorf("glue trigger: StartJobRun failed: %w", e)
				if got := launchError(wrapped); isOutcomeUnknown(got) != tt.wantUnknown || (!tt.wantUnknown && !errors.Is(got, wrapped)) {
					t.Errorf("launchError(%v) = %#v; want OUTCOME_UNKNOWN %v, else the error as is", wrapped, got, tt.wantUnknown)
				}
			}
		})
	}
}

// isOutcomeUnknown reports whether err is a *JobFailedError of category OUTCOME_UNKNOWN.
func isOutcomeUnknown(err error) bool {
	var jobErr *JobFailedError
	return errors.As(err, &jobErr) && jobErr.Category == types.FailureOutcomeUnknown
}

// TestLaunchSentOnce runs the real SDK clients against a fake endpoint: the
// launch call makes one attempt whatever the answer, and the answer decides
// between a rejection (retried by the Trigger state) and OUTCOME_UNKNOWN.
func TestLaunchSentOnce(t *testing.T) {
	creds := aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
		return aws.Credentials{AccessKeyID: "a", SecretAccessKey: "b"}, nil
	})
	launches := map[string]func(ctx context.Context, url string) error{
		"glue": func(ctx context.Context, url string) error {
			client := glue.New(glue.Options{Region: "us-east-1", BaseEndpoint: aws.String(url), Credentials: creds})
			_, err := ExecuteGlue(ctx, &types.GlueTriggerConfig{JobName: "j"}, client)
			return err
		},
		"emr": func(ctx context.Context, url string) error {
			client := emr.New(emr.Options{Region: "us-east-1", BaseEndpoint: aws.String(url), Credentials: creds})
			_, err := ExecuteEMR(ctx, &types.EMRTriggerConfig{ClusterID: "j-1", StepName: "s", Command: "s3://b/x.jar"}, client)
			return err
		},
	}
	answers := []struct {
		name        string
		respond     func(w http.ResponseWriter)
		wantUnknown bool
	}{
		{name: "throttled", respond: func(w http.ResponseWriter) {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"__type":"ThrottlingException","message":"Rate exceeded"}`))
		}},
		{name: "server error", wantUnknown: true, respond: func(w http.ResponseWriter) {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{"__type":"InternalFailure","message":"internal"}`))
		}},
		{name: "connection reset", wantUnknown: true, respond: func(w http.ResponseWriter) {
			conn, _, err := w.(http.Hijacker).Hijack()
			if err == nil {
				_ = conn.Close()
			}
		}},
	}
	for service, launch := range launches {
		for _, a := range answers {
			t.Run(service+"/"+a.name, func(t *testing.T) {
				var calls atomic.Int32
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					calls.Add(1)
					a.respond(w)
				}))
				defer srv.Close()

				err := launch(context.Background(), srv.URL)
				if err == nil {
					t.Fatal("launch succeeded, want an error")
				}
				if isOutcomeUnknown(err) != a.wantUnknown {
					t.Errorf("launch error = %#v; want OUTCOME_UNKNOWN %v", err, a.wantUnknown)
				}
				if n := calls.Load(); n != 1 {
					t.Errorf("launch sent %d times, want once", n)
				}
			})
		}
	}
}
