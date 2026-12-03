package dependencygraph

import (
	"fmt"

	"github.com/nguiland/platform-apps-git-event-listener/internal/k8s"
)

type DependencyGraphValidator struct {
	graphsByNamespace map[string]*Graph
}

func NewDependencyGraphValidator(
	graphsByNamespace map[string]*Graph,
) *DependencyGraphValidator {
	return &DependencyGraphValidator{
		graphsByNamespace: graphsByNamespace,
	}
}

func (v *DependencyGraphValidator) Validate() error {
	repositorySet, parentsByRepository := v.relationships()

	if err := v.validateDependencies(
		repositorySet,
		parentsByRepository,
	); err != nil {
		return err
	}

	return v.validateNoCycles(parentsByRepository)
}

func (v *DependencyGraphValidator) relationships() (
	map[k8s.Resource]struct{},
	map[k8s.Resource][]k8s.Resource,
) {
	repositorySet := make(
		map[k8s.Resource]struct{},
	)

	parentsByRepository := make(
		map[k8s.Resource][]k8s.Resource,
	)

	for _, graph := range v.graphsByNamespace {
		for _, repository := range graph.Repositories() {
			repositorySet[repository] = struct{}{}
			parentsByRepository[repository] = graph.Parents(repository)
		}
	}

	return repositorySet, parentsByRepository
}

func (v *DependencyGraphValidator) validateDependencies(
	repositorySet map[k8s.Resource]struct{},
	parentsByRepository map[k8s.Resource][]k8s.Resource,
) error {
	for repository, parents := range parentsByRepository {
		for _, parent := range parents {
			if _, exists := repositorySet[parent]; !exists {
				return fmt.Errorf(
					"repository %q depends on undefined repository %q",
					repository,
					parent,
				)
			}
		}
	}

	return nil
}

func (v *DependencyGraphValidator) validateNoCycles(
	parentsByRepository map[k8s.Resource][]k8s.Resource,
) error {
	visited := make(map[k8s.Resource]bool)
	visiting := make(map[k8s.Resource]bool)

	for repository := range parentsByRepository {
		if err := v.visitRepository(
			repository,
			parentsByRepository,
			visited,
			visiting,
		); err != nil {
			return err
		}
	}

	return nil
}

func (v *DependencyGraphValidator) visitRepository(
	repository k8s.Resource,
	parentsByRepository map[k8s.Resource][]k8s.Resource,
	visited map[k8s.Resource]bool,
	visiting map[k8s.Resource]bool,
) error {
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

	for _, parent := range parentsByRepository[repository] {
		if err := v.visitRepository(
			parent,
			parentsByRepository,
			visited,
			visiting,
		); err != nil {
			return err
		}
	}

	delete(visiting, repository)
	visited[repository] = true

	return nil
}
