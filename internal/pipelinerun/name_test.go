package pipelinerun

import (
	"testing"

	"github.com/nguiland/platform-apps-git-event-listener/internal/k8s"
)

func TestName_RetryCountIsGreaterThan0_CreateUniquePipelineRunName(t *testing.T) {
	args := NameArgs{
		Repository: k8s.Resource{
			Namespace: "apps",
			Name:      "service",
		},
		Pipeline: &k8s.Resource{
			Name: "build",
		},
		Revision: "abc123",
		Sequence: 7,
	}

	firstAttempt := Name(args)
	args.RetryCount = 1
	retryAttempt := Name(args)

	if firstAttempt == retryAttempt {
		t.Fatalf("retry name %q matches the first attempt", retryAttempt)
	}
	if len(retryAttempt) > 63 {
		t.Errorf("retry name length = %d, want <= 63", len(retryAttempt))
	}
	if err := ValidateName(args); err != nil {
		t.Errorf("ValidateName() error = %v", err)
	}
}
