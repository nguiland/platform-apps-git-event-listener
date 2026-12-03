package dependencygraph

import (
	"context"
	"fmt"
	"log"
	"time"

	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/dynamic/dynamicinformer"
	"k8s.io/client-go/tools/cache"
)

const resyncPeriod = 0

type Watcher struct {
	dynamicClient dynamic.Interface
	store         *Store
	config        *Config
}

func NewWatcher(
	dynamicClient dynamic.Interface,
	store *Store,
	config *Config,
) *Watcher {
	return &Watcher{
		dynamicClient: dynamicClient,
		store:         store,
		config:        config,
	}
}

func (w *Watcher) Start(ctx context.Context) error {
	informerFactory := dynamicinformer.NewFilteredDynamicSharedInformerFactory(
		w.dynamicClient,
		resyncPeriod,
		metav1.NamespaceAll,
		nil,
	)

	informer := informerFactory.
		ForResource(w.config.gvr).
		Informer()

	_, err := informer.AddEventHandler(
		cache.ResourceEventHandlerFuncs{
			AddFunc: func(any) {
				w.refresh(ctx)
			},
			UpdateFunc: func(oldValue, newValue any) {
				oldResource := oldValue.(*unstructured.Unstructured)
				newResource := newValue.(*unstructured.Unstructured)

				if equality.Semantic.DeepEqual(
					oldResource.Object["spec"],
					newResource.Object["spec"],
				) {
					return
				}

				w.refresh(ctx)
			},
			DeleteFunc: func(any) {
				w.refresh(ctx)
			},
		},
	)
	if err != nil {
		return fmt.Errorf(
			"failed to register dependency graph event handlers: %w",
			err,
		)
	}

	go func() {
		log.Printf(
			"starting dependency graph watcher; scope=all-namespaces",
		)

		informerFactory.Start(
			ctx.Done(),
		)

		if !cache.WaitForCacheSync(
			ctx.Done(),
			informer.HasSynced,
		) {
			log.Printf(
				"dependency graph watcher failed to synchronize cache",
			)

			return
		}

		log.Printf(
			"dependency graph watcher cache synchronized",
		)
	}()

	return nil
}

func (w *Watcher) refresh(ctx context.Context) {
	timeoutCtx, cancel := context.WithTimeout(
		ctx,
		30*time.Second,
	)
	defer cancel()

	graphsByNamespace, err := w.config.Load(
		timeoutCtx,
		w.dynamicClient,
	)
	if err != nil {
		log.Printf(
			"failed to reload dependency graphs; keeping current configuration: %v",
			err,
		)

		return
	}

	w.store.Replace(graphsByNamespace)

	log.Printf(
		"reloaded dependency graphs; scope=all-namespaces namespaces=%d",
		len(graphsByNamespace),
	)
}
