package dependencygraph

import (
	"context"
	"fmt"

	"github.com/nguiland/platform-apps-git-event-listener/internal/k8s"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
)

type Config struct {
	gvr schema.GroupVersionResource
}

func NewConfig() *Config {
	return &Config{
		gvr: schema.GroupVersionResource{
			Group:    "cicd.nguiland.io",
			Version:  "v1alpha1",
			Resource: "dependencygraphs",
		},
	}
}

func (c *Config) Load(
	ctx context.Context,
	client dynamic.Interface,
) (map[string]*Graph, error) {
	resources, err := client.
		Resource(c.gvr).
		List(
			ctx,
			metav1.ListOptions{},
		)
	if err != nil {
		return nil, fmt.Errorf(
			"failed to list DependencyGraphs: %w",
			err,
		)
	}

	dependenciesByNamespace := make(map[string]map[string][]k8s.Resource)

	for _, resource := range resources.Items {
		namespace, dependenciesByRepository, err := c.parseGraph(
			&resource,
		)
		if err != nil {
			return nil, fmt.Errorf(
				"invalid DependencyGraph %s/%s: %w",
				resource.GetNamespace(),
				resource.GetName(),
				err,
			)
		}

		if dependenciesByNamespace[namespace] == nil {
			dependenciesByNamespace[namespace] = make(map[string][]k8s.Resource)
		}

		for repositoryName, dependencies := range dependenciesByRepository {
			if _, exists := dependenciesByNamespace[namespace][repositoryName]; exists {
				return nil, fmt.Errorf(
					"duplicate repository %q across DependencyGraphs in namespace %q",
					repositoryName,
					namespace,
				)
			}
			dependenciesByNamespace[namespace][repositoryName] = dependencies
		}
	}

	graphsByNamespace := make(map[string]*Graph, len(dependenciesByNamespace))
	for namespace, dependenciesByRepository := range dependenciesByNamespace {
		graph, err := NewGraph(namespace, dependenciesByRepository)
		if err != nil {
			return nil, fmt.Errorf(
				"invalid dependency graph in namespace %q: %w",
				namespace,
				err,
			)
		}
		graphsByNamespace[namespace] = graph
	}

	validator := NewDependencyGraphValidator(graphsByNamespace)
	if err := validator.Validate(); err != nil {
		return nil, fmt.Errorf(
			"invalid dependency graphs: %w",
			err,
		)
	}

	return graphsByNamespace, nil
}

func (c *Config) parseGraph(
	resource *unstructured.Unstructured,
) (string, map[string][]k8s.Resource, error) {
	namespace := resource.GetNamespace()
	if namespace == "" {
		return "", nil, fmt.Errorf("metadata.namespace is required")
	}

	repositories, found, err := unstructured.NestedSlice(
		resource.Object,
		"spec",
		"repositories",
	)
	if err != nil {
		return "", nil, fmt.Errorf(
			"failed to read spec.repositories: %w",
			err,
		)
	}

	if !found || len(repositories) == 0 {
		return "", nil, fmt.Errorf(
			"missing spec.repositories",
		)
	}

	dependenciesByRepository, err := c.buildDependenciesByRepository(
		namespace,
		repositories,
	)
	if err != nil {
		return "", nil, err
	}

	return namespace, dependenciesByRepository, nil
}

func (c *Config) buildDependenciesByRepository(
	namespace string,
	repositories []any,
) (map[string][]k8s.Resource, error) {
	dependenciesByRepository := make(
		map[string][]k8s.Resource,
		len(repositories),
	)

	for i, value := range repositories {
		name, dependencies, err := c.parseRepository(
			namespace,
			i,
			value,
		)
		if err != nil {
			return nil, err
		}

		if _, exists := dependenciesByRepository[name]; exists {
			return nil, fmt.Errorf(
				"duplicate repository %q",
				name,
			)
		}

		dependenciesByRepository[name] = dependencies
	}

	return dependenciesByRepository, nil
}

func (c *Config) parseRepository(
	namespace string,
	repositoryIndex int,
	value any,
) (string, []k8s.Resource, error) {
	repository, ok := value.(map[string]any)
	if !ok {
		return "", nil, fmt.Errorf(
			"spec.repositories[%d] must be an object",
			repositoryIndex,
		)
	}

	name, found, err := unstructured.NestedString(
		repository,
		"name",
	)
	if err != nil {
		return "", nil, fmt.Errorf(
			"failed to read spec.repositories[%d].name: %w",
			repositoryIndex,
			err,
		)
	}

	if !found || name == "" {
		return "", nil, fmt.Errorf(
			"spec.repositories[%d].name is required",
			repositoryIndex,
		)
	}

	dependencies, found, err := unstructured.NestedSlice(
		repository,
		"dependencies",
	)
	if err != nil {
		return "", nil, fmt.Errorf(
			"failed to read spec.repositories[%d].dependencies: %w",
			repositoryIndex,
			err,
		)
	}

	if !found {
		dependencies = []any{}
	}

	repositoryDependencies, err := c.parseDependencies(
		namespace,
		repositoryIndex,
		dependencies,
	)
	if err != nil {
		return "", nil, err
	}

	return name, repositoryDependencies, nil
}

func (c *Config) parseDependencies(
	namespace string,
	repositoryIndex int,
	dependencies []any,
) ([]k8s.Resource, error) {
	repositoryDependencies := make(
		[]k8s.Resource,
		0,
		len(dependencies),
	)

	for dependencyIndex, value := range dependencies {
		dependency, err := c.parseDependency(
			namespace,
			repositoryIndex,
			dependencyIndex,
			value,
		)
		if err != nil {
			return nil, err
		}

		repositoryDependencies = append(
			repositoryDependencies,
			dependency,
		)
	}

	return repositoryDependencies, nil
}

func (c *Config) parseDependency(
	namespace string,
	repositoryIndex int,
	dependencyIndex int,
	value any,
) (k8s.Resource, error) {
	dependency, ok := value.(map[string]any)
	if !ok {
		return k8s.Resource{}, fmt.Errorf(
			"spec.repositories[%d].dependencies[%d] must be an object",
			repositoryIndex,
			dependencyIndex,
		)
	}

	name, found, err := unstructured.NestedString(
		dependency,
		"name",
	)
	if err != nil {
		return k8s.Resource{}, fmt.Errorf(
			"failed to read spec.repositories[%d].dependencies[%d].name: %w",
			repositoryIndex,
			dependencyIndex,
			err,
		)
	}

	if !found || name == "" {
		return k8s.Resource{}, fmt.Errorf(
			"spec.repositories[%d].dependencies[%d].name is required",
			repositoryIndex,
			dependencyIndex,
		)
	}

	dependencyNamespace, found, err := unstructured.NestedString(
		dependency,
		"namespace",
	)
	if err != nil {
		return k8s.Resource{}, fmt.Errorf(
			"failed to read spec.repositories[%d].dependencies[%d].namespace: %w",
			repositoryIndex,
			dependencyIndex,
			err,
		)
	}
	if !found {
		dependencyNamespace = namespace
	} else if dependencyNamespace == "" {
		return k8s.Resource{}, fmt.Errorf(
			"spec.repositories[%d].dependencies[%d].namespace cannot be empty",
			repositoryIndex,
			dependencyIndex,
		)
	}

	return k8s.NewResource(
		dependencyNamespace,
		name,
	), nil
}
