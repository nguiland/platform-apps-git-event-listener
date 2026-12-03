package dependencygraph

import (
	"errors"
	"fmt"
	"sort"

	"github.com/nguiland/platform-apps-git-event-listener/internal/k8s"
)

type Graph struct {
	namespace string

	parentsByChild   map[k8s.Resource][]k8s.Resource
	childrenByParent map[k8s.Resource][]k8s.Resource
}

func NewGraph(
	namespace string,
	dependenciesByRepository map[string][]k8s.Resource,
) (*Graph, error) {
	if namespace == "" {
		return nil, errors.New("namespace cannot be empty")
	}

	if len(dependenciesByRepository) == 0 {
		return nil, errors.New("dependency graph contains no repositories")
	}

	graph := &Graph{
		namespace: namespace,

		parentsByChild:   make(map[k8s.Resource][]k8s.Resource, len(dependenciesByRepository)),
		childrenByParent: make(map[k8s.Resource][]k8s.Resource),
	}

	if err := graph.buildParentsByChild(dependenciesByRepository); err != nil {
		return nil, err
	}

	if err := graph.buildChildrenByParent(); err != nil {
		return nil, err
	}

	if err := graph.validate(); err != nil {
		return nil, err
	}

	return graph, nil
}

func (g *Graph) buildParentsByChild(dependenciesByRepository map[string][]k8s.Resource) error {
	for repositoryName, dependencies := range dependenciesByRepository {
		if repositoryName == "" {
			return errors.New("repository name cannot be empty")
		}

		repository := k8s.NewResource(
			g.namespace,
			repositoryName,
		)

		g.parentsByChild[repository] = append(
			[]k8s.Resource(nil),
			dependencies...,
		)
	}

	return nil
}

func (g *Graph) buildChildrenByParent() error {
	for child, parents := range g.parentsByChild {
		for _, parent := range parents {
			if parent == child {
				return fmt.Errorf(
					"repository %q cannot depend on itself",
					child,
				)
			}

			g.childrenByParent[parent] = append(
				g.childrenByParent[parent],
				child,
			)
		}
	}

	return nil
}

func (g *Graph) Parents(child k8s.Resource) []k8s.Resource {
	return append(
		[]k8s.Resource(nil),
		g.parentsByChild[child]...,
	)
}

func (g *Graph) Children(parent k8s.Resource) []k8s.Resource {
	return append(
		[]k8s.Resource(nil),
		g.childrenByParent[parent]...,
	)
}

func (g *Graph) Contains(repository k8s.Resource) bool {
	_, exists := g.parentsByChild[repository]
	return exists
}

func (g *Graph) validate() error {
	visited := make(map[k8s.Resource]bool)
	visiting := make(map[k8s.Resource]bool)

	var visit func(k8s.Resource) error

	visit = func(repository k8s.Resource) error {
		if visiting[repository] {
			return fmt.Errorf(
				"dependency cycle detected involving %q",
				repository,
			)
		}

		if visited[repository] {
			return nil
		}

		visiting[repository] = true

		for _, parent := range g.parentsByChild[repository] {
			if _, exists := g.parentsByChild[parent]; !exists {
				continue
			}

			if err := visit(parent); err != nil {
				return err
			}
		}

		delete(visiting, repository)
		visited[repository] = true

		return nil
	}

	for repository := range g.parentsByChild {
		if err := visit(repository); err != nil {
			return err
		}
	}

	return nil
}

func (g *Graph) Repositories() []k8s.Resource {
	repositories := make([]k8s.Resource, 0, len(g.parentsByChild))

	for repository := range g.parentsByChild {
		repositories = append(repositories, repository)
	}

	sort.Slice(repositories, func(i, j int) bool {
		if repositories[i].Namespace != repositories[j].Namespace {
			return repositories[i].Namespace < repositories[j].Namespace
		}

		return repositories[i].Name < repositories[j].Name
	})

	return repositories
}
