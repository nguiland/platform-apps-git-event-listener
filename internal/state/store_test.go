package state

import "testing"

func TestBuildExists_BuildStatusIsFailed_ReturnTrue(t *testing.T) {
	repositoryState := &RepositoryState{
		Builds: []Build{
			{
				Revision: "abc123",
				Status:   BuildStatusFailed,
			},
		},
	}

	if !buildExists(repositoryState, "abc123") {
		t.Fatal("buildExists() = false, want failed queued build to be deduplicated")
	}
}
