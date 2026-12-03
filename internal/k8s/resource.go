package k8s

import "fmt"

type Resource struct {
	Name      string `json:"name"`
	Namespace string `json:"namespace"`
}

func NewResource(
	namespace string,
	name string,
) Resource {
	return Resource{
		Namespace: namespace,
		Name:      name,
	}
}

func (r Resource) String() string {
	return fmt.Sprintf(
		"%s/%s",
		r.Namespace,
		r.Name,
	)
}

var _ fmt.Stringer = Resource{}
