package pipelinerun

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"

	"github.com/nguiland/platform-apps-git-event-listener/internal/k8s"
	"k8s.io/apimachinery/pkg/util/validation"
)

type NameArgs struct {
	Repository k8s.Resource
	Pipeline   *k8s.Resource
	Revision   string
	Sequence   uint64
	RetryCount uint32
}

func Name(
	args NameArgs,
) string {
	pipelineName := strings.TrimSpace(args.Pipeline.Name)
	sequence := strconv.FormatUint(args.Sequence, 10)

	input := fmt.Sprintf(
		"%s/%s@%s",
		args.Repository.Namespace,
		args.Repository.Name,
		args.Revision,
	)
	if args.RetryCount > 0 {
		input += "\x00retry=" + strconv.FormatUint(uint64(args.RetryCount), 10)
	}

	hash := sha256.Sum256([]byte(input))
	hashString := hex.EncodeToString(hash[:])

	const separator = "-"
	maxHashLength := 63 - len(pipelineName) - len(sequence) - 2*len(separator)

	if len(hashString) > maxHashLength {
		hashString = hashString[:maxHashLength]
	}

	return pipelineName + separator + hashString + separator + sequence
}

func ValidateName(
	args NameArgs,
) error {
	pipelineName := strings.TrimSpace(args.Pipeline.Name)
	sequence := strconv.FormatUint(args.Sequence, 10)

	if errs := validation.IsDNS1123Label(pipelineName); len(errs) > 0 {
		return fmt.Errorf(
			"invalid pipeline name %q: %s",
			pipelineName,
			strings.Join(errs, "; "),
		)
	}

	const separator = "-"
	maxHashLength := 63 - len(pipelineName) - len(sequence) - 2*len(separator)

	if maxHashLength < 1 {
		return fmt.Errorf(
			"pipeline name %q is too long for a PipelineRun name",
			pipelineName,
		)
	}

	return nil
}
