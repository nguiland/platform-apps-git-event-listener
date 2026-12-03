package dependencygraph

import (
	"context"
	"strings"
	"testing"

	"github.com/nguiland/platform-apps-git-event-listener/internal/k8s"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/dynamic/fake"
)

func TestLoad_MultipleGraphsAreInOneNamespace_AggregateRepositories(t *testing.T) {
	client := fake.NewSimpleDynamicClient(
		runtime.NewScheme(),
		dependencyGraphResource("team-a", "first", map[string]any{
			"name": "application",
			"dependencies": []any{
				map[string]any{"name": "library"},
			},
		}),
		dependencyGraphResource("team-a", "second", map[string]any{"name": "library"}),
		dependencyGraphResource("team-b", "first", map[string]any{"name": "application"}),
	)

	graphs, err := NewConfig().Load(context.Background(), client)
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}

	store := NewStore(graphs)
	teamAGraph, exists := store.Get("team-a")
	if !exists {
		t.Fatal("Get(team-a) did not find graph")
	}
	if repositories := teamAGraph.Repositories(); len(repositories) != 2 {
		t.Fatalf("team-a graph has %d repositories, want 2", len(repositories))
	}

	application := k8s.NewResource("team-a", "application")
	parents := teamAGraph.Parents(application)
	if len(parents) != 1 || parents[0] != k8s.NewResource("team-a", "library") {
		t.Errorf("application parents = %v, want team-a/library", parents)
	}

	teamBGraph, exists := store.Get("team-b")
	if !exists {
		t.Fatal("Get(team-b) did not find graph")
	}
	teamBRepositories := teamBGraph.Repositories()
	if len(teamBRepositories) != 1 || teamBRepositories[0].Namespace != "team-b" {
		t.Errorf("team-b repositories = %v, want only team-b/application", teamBRepositories)
	}
}

func TestLoad_RepositoryIsDuplicatedAcrossGraphs_ReturnError(t *testing.T) {
	client := fake.NewSimpleDynamicClient(
		runtime.NewScheme(),
		dependencyGraphResource("team-a", "first", map[string]any{"name": "repository"}),
		dependencyGraphResource("team-a", "second", map[string]any{"name": "repository"}),
	)

	_, err := NewConfig().Load(context.Background(), client)
	if err == nil || !strings.Contains(err.Error(), `duplicate repository "repository" across DependencyGraphs in namespace "team-a"`) {
		t.Fatalf("Load() error = %v, want duplicate repository error in team-a", err)
	}
}

func TestLoad_CrossNamespaceDependencyTargetIsDefined_ResolveReference(t *testing.T) {
	client := fake.NewSimpleDynamicClient(
		runtime.NewScheme(),
		dependencyGraphResource("team-a", "application", map[string]any{
			"name": "application",
			"dependencies": []any{
				map[string]any{
					"name":      "shared-library",
					"namespace": "team-b",
				},
			},
		}),
		dependencyGraphResource("team-b", "libraries", map[string]any{"name": "shared-library"}),
	)

	graphs, err := NewConfig().Load(context.Background(), client)
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}

	application := k8s.NewResource("team-a", "application")
	parents := graphs["team-a"].Parents(application)
	if len(parents) != 1 || parents[0] != k8s.NewResource("team-b", "shared-library") {
		t.Fatalf("application parents = %v, want team-b/shared-library", parents)
	}
}

func TestLoad_CrossNamespaceDependencyTargetIsMissing_ReturnError(t *testing.T) {
	client := fake.NewSimpleDynamicClient(
		runtime.NewScheme(),
		dependencyGraphResource("team-a", "application", map[string]any{
			"name": "application",
			"dependencies": []any{
				map[string]any{
					"name":      "missing",
					"namespace": "team-b",
				},
			},
		}),
	)

	_, err := NewConfig().Load(context.Background(), client)
	if err == nil || !strings.Contains(err.Error(), `team-b/missing`) {
		t.Fatalf("Load() error = %v, want undefined team-b/missing dependency", err)
	}
}

func dependencyGraphResource(namespace, name string, repositories ...map[string]any) *unstructured.Unstructured {
	repositoryValues := make([]any, len(repositories))
	for i, repository := range repositories {
		repositoryValues[i] = repository
	}

	return &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": "cicd.nguiland.io/v1alpha1",
			"kind":       "DependencyGraph",
			"metadata": map[string]any{
				"name":      name,
				"namespace": namespace,
			},
			"spec": map[string]any{
				"repositories": repositoryValues,
			},
		},
	}
}
