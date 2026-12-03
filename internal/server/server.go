package server

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"os"
	"time"

	"github.com/nguiland/platform-apps-git-event-listener/internal/dependencygraph"
	"github.com/nguiland/platform-apps-git-event-listener/internal/health"
	"github.com/nguiland/platform-apps-git-event-listener/internal/nats"
	"github.com/nguiland/platform-apps-git-event-listener/internal/pipelinerun"
	"github.com/nguiland/platform-apps-git-event-listener/internal/state"
	tektonclient "github.com/tektoncd/pipeline/pkg/client/clientset/versioned"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
)

const applicationName = "git-event-listener"

const (
	schedulerInterval = 5 * time.Second
	schedulerTimeout  = 2 * time.Minute
)

type Server struct {
	kubeClient    kubernetes.Interface
	dynamicClient dynamic.Interface

	namespace string

	natsClient *nats.Client

	natsConsumer *nats.Consumer

	buildStateStore *state.Store

	dependencyGraphStore *dependencygraph.Store

	dependencyGraphConfig *dependencygraph.Config

	scheduler *Scheduler
}

func NewServer(ctx context.Context) (*Server, error) {
	config, err := kubernetesConfig()
	if err != nil {
		return nil, fmt.Errorf("failed to create Kubernetes config: %w", err)
	}

	tektonClient, err := tektonclient.NewForConfig(config)
	if err != nil {
		return nil, fmt.Errorf("failed to create Tekton client: %w", err)
	}

	kubeClient, err := kubernetes.NewForConfig(config)
	if err != nil {
		return nil, fmt.Errorf(
			"failed to create Kubernetes client: %w",
			err,
		)
	}

	dynamicClient, err := dynamic.NewForConfig(config)
	if err != nil {
		return nil, fmt.Errorf(
			"failed to create Kubernetes dynamic client: %w",
			err,
		)
	}

	namespace := os.Getenv("NAMESPACE")
	if namespace == "" {
		namespace = "local"
	}

	natsClient, err := nats.NewClient()
	if err != nil {
		return nil, fmt.Errorf(
			"failed to create NATS client: %w",
			err,
		)
	}

	dependencyGraphConfig := dependencygraph.NewConfig()

	graphsByNamespace, err := dependencyGraphConfig.Load(
		ctx,
		dynamicClient,
	)
	if err != nil {
		natsClient.Close()

		return nil, fmt.Errorf(
			"failed to load dependency graphs: %w",
			err,
		)
	}

	jetStream := natsClient.JetStream()

	buildStateStore, err := state.NewStore(ctx, jetStream)
	if err != nil {
		natsClient.Close()

		return nil, fmt.Errorf(
			"failed to build state store: %w",
			err,
		)
	}

	dependencyGraphStore := dependencygraph.NewStore(graphsByNamespace)

	natsConsumer := nats.NewConsumer(
		jetStream,
		buildStateStore,
		dependencyGraphStore,
	)

	httpClient := &http.Client{
		Timeout: 30 * time.Second,
	}

	pipelineRunClient := pipelinerun.NewClient(
		tektonClient,
		httpClient,
	)

	scheduler := NewScheduler(
		schedulerInterval,
		schedulerTimeout,
		buildStateStore,
		dependencyGraphStore,
		pipelineRunClient,
	)

	return &Server{
		kubeClient:    kubeClient,
		dynamicClient: dynamicClient,

		namespace: namespace,

		natsClient: natsClient,

		natsConsumer: natsConsumer,

		buildStateStore: buildStateStore,

		dependencyGraphStore: dependencyGraphStore,

		dependencyGraphConfig: dependencyGraphConfig,

		scheduler: scheduler,
	}, nil
}

func (s *Server) Start(ctx context.Context) error {
	defer s.natsClient.Close()

	mux := http.NewServeMux()
	mux.HandleFunc("/health", health.Handler)

	addr := os.Getenv("HTTP_ADDR")
	if addr == "" {
		addr = ":8080"
	}

	httpServer := &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	log.Printf(
		"starting %s health endpoint on %s namespace=%s namespaces=%d",
		applicationName,
		addr,
		s.namespace,
		s.dependencyGraphStore.Len(),
	)

	go func() {
		if err := httpServer.ListenAndServe(); err != nil &&
			err != http.ErrServerClosed {
			log.Printf(
				"health server failed: %v",
				err,
			)
		}
	}()

	dependencyGraphWatcher := dependencygraph.NewWatcher(
		s.dynamicClient,
		s.dependencyGraphStore,
		s.dependencyGraphConfig,
	)

	if err := dependencyGraphWatcher.Start(ctx); err != nil {
		return err
	}

	s.scheduler.start(ctx)

	return s.natsConsumer.Start(ctx)
}
