package pipelinerun

import (
	"context"

	"fmt"
	"log"
	"net/http"

	"time"

	"github.com/nguiland/platform-apps-git-event-listener/internal/events"
	"github.com/nguiland/platform-apps-git-event-listener/internal/k8s"

	pipelinev1 "github.com/tektoncd/pipeline/pkg/apis/pipeline/v1"
	tektonclient "github.com/tektoncd/pipeline/pkg/client/clientset/versioned"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"k8s.io/apimachinery/pkg/util/wait"
)

type PipelineRunClient struct {
	tektonClient tektonclient.Interface
	httpClient   *http.Client
}

func NewClient(
	tektonClient tektonclient.Interface,
	httpClient *http.Client,
) *PipelineRunClient {
	return &PipelineRunClient{
		tektonClient: tektonClient,
		httpClient:   httpClient,
	}
}

func (c *PipelineRunClient) Delete(
	ctx context.Context,
	namespace string,
	name string,
) error {
	err := c.tektonClient.
		TektonV1().
		PipelineRuns(namespace).
		Delete(ctx, name, metav1.DeleteOptions{})

	if err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf(
			"failed to delete PipelineRun %q: %w",
			name,
			err,
		)
	}

	return nil
}

func (c *PipelineRunClient) WaitForDeletion(
	ctx context.Context,
	namespace string,
	name string,
) error {
	err := wait.PollUntilContextTimeout(
		ctx,
		500*time.Millisecond,
		30*time.Second,
		true,
		func(ctx context.Context) (bool, error) {
			_, err := c.tektonClient.
				TektonV1().
				PipelineRuns(namespace).
				Get(ctx, name, metav1.GetOptions{})

			if apierrors.IsNotFound(err) {
				return true, nil
			}

			if err != nil {
				return false, err
			}

			return false, nil
		},
	)

	if err != nil {
		return fmt.Errorf(
			"timed out waiting for PipelineRun %q to be deleted: %w",
			name,
			err,
		)
	}

	return nil
}

func (c *PipelineRunClient) ForwardToEventListener(
	ctx context.Context,
	pipeline *k8s.Resource,
	address string,
	pipelineRunName string,
	payload []byte,
) error {
	log.Printf(
		"forwarding event to EventListener pipeline=%s address=%s pipelineRun=%s",
		pipeline,
		address,
		pipelineRunName,
	)

	return events.ForwardEvent(
		ctx,
		c.httpClient,
		address,
		payload,
		pipelineRunName,
	)
}

func (c *PipelineRunClient) Get(
	ctx context.Context,
	namespace string,
	name string,
) (*pipelinev1.PipelineRun, error) {
	return c.tektonClient.
		TektonV1().
		PipelineRuns(namespace).
		Get(
			ctx,
			name,
			metav1.GetOptions{},
		)
}
