/*
Copyright 2026 The KubeEdge Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package metaserver

import (
	"fmt"
	"net/http"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	apirequest "k8s.io/apiserver/pkg/endpoints/request"

	v2 "github.com/kubeedge/kubeedge/edge/pkg/metamanager/dao/v2"
)

// checkRequest refuses the resource requests whose key would name something else than the path that
// the pod's right was checked for: the key has no place for all that a path can say. No API server
// serves such paths, but for objects and namespaces named "null".
func checkRequest(info *apirequest.RequestInfo) error {
	resource := schema.GroupResource{Group: info.APIGroup, Resource: info.Resource}
	switch {
	case info.APIVersion == "", info.Resource == "", info.APIPrefix == "apis" && info.APIGroup == "":
		// As in "/api//namespaces/a//". A key without a resource type names all objects on the node.
		return notFound(info, resource)
	case info.Namespace == v2.NullNamespace, info.Name == v2.NullName:
		// In a key this stands for "all namespaces" and for "no name".
		return apierrors.NewBadRequest(fmt.Sprintf("MetaServer does not serve a namespace or an object named %q", v2.NullName))
	case info.APIGroup == v2.GroupCore:
		// In a key this stands for the legacy group, whose name is empty.
		return notFound(info, resource)
	case info.Resource == "namespaces" && info.Namespace != "" && info.Namespace != info.Name:
		// As in "namespaces/a/namespaces/b". Namespaces are in no namespace, so the key drops "a".
		return notFound(info, resource)
	}
	return nil
}

func notFound(info *apirequest.RequestInfo, resource schema.GroupResource) error {
	return apierrors.NewGenericServerResponse(http.StatusNotFound, info.Verb, resource, info.Name, "", 0, false)
}

// isAction reports whether a create asks for one of MetaServer's own actions, which
// have the place of the name in the path, as in "pods/restart".
func isAction(info *apirequest.RequestInfo, resource, action string) bool {
	return info.APIGroup == "" && info.Resource == resource && info.Name == action && info.Subresource == ""
}

// isPodSubresource reports whether the request is for this subresource of a pod. Other
// resource types may have one of the same name.
func isPodSubresource(info *apirequest.RequestInfo, subresource string) bool {
	return info.APIGroup == "" && info.Resource == "pods" && info.Subresource == subresource
}
