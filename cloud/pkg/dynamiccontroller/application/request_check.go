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

package application

import (
	"errors"
	"fmt"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/validation/path"
	"k8s.io/apimachinery/pkg/util/sets"

	policyv1alpha1 "github.com/kubeedge/api/apis/policy/v1alpha1"
	reliablesyncsv1alpha1 "github.com/kubeedge/api/apis/reliablesyncs/v1alpha1"
	"github.com/kubeedge/kubeedge/pkg/metaserver"
)

// ownGroups are the API groups whose objects only cloudcore writes. MetaServer takes the roles and
// bindings of an edge node's pods from those of policy.kubeedge.io, so a pod that writes them raises
// its own rights. Those of reliablesyncs.kubeedge.io record what cloudcore has sent to each node.
var ownGroups = sets.New(policyv1alpha1.GroupName, reliablesyncsv1alpha1.GroupName)

// checkRequest refuses the requests of edge nodes that cloudcore must not carry out. MetaServer
// has checked the pod's rights, but kube-apiserver sees only cloudcore, which has more rights.
func checkRequest(app *metaserver.Application) error {
	gvr, ns, name := metaserver.ParseKey(app.Key)
	subresources := []string{app.Subresource}
	if app.Verb == metaserver.Patch {
		// A patch takes its name and its subresources from the option.
		var pi metaserver.PatchInfo
		if err := app.OptionTo(&pi); err != nil {
			return apierrors.NewBadRequest(err.Error())
		}
		subresources = append(subresources, pi.Subresources...)
		name = pi.Name
	}

	// The client joins these into a path and cleans it, so with ".." the request would go to
	// another object than the one MetaServer has checked the pod's rights for.
	for _, segment := range append([]string{gvr.Group, gvr.Version, gvr.Resource, ns, name}, subresources...) {
		if msgs := path.IsValidPathSegmentName(segment); len(msgs) > 0 {
			return apierrors.NewBadRequest(fmt.Sprintf("invalid part %q of the request path: %v", segment, msgs))
		}
	}

	// The client leaves an empty part out, and the next one would take its place.
	if gvr.Version == "" || gvr.Resource == "" {
		return apierrors.NewBadRequest(fmt.Sprintf("no version or resource in the request path %q", app.Key))
	}

	resource := gvr.GroupResource()
	for _, subresource := range subresources {
		if subresource == "" {
			continue
		}
		withSubresource := resource
		withSubresource.Resource += "/" + subresource
		switch {
		case gvr.Resource == "namespaces" && subresource != "status" && subresource != "finalize":
			// In the path of a Namespace, any other subresource is a resource type in that namespace,
			// so "namespaces/other/configmaps" would name all ConfigMaps of the namespace "other".
			return apierrors.NewBadRequest(fmt.Sprintf("namespaces have no subresource %q", subresource))
		case app.Verb == metaserver.List, app.Verb == metaserver.Watch:
			// The subresource would be dropped, and the objects themselves returned.
			return apierrors.NewMethodNotSupported(withSubresource, string(app.Verb))
		case subresource == "proxy":
			// A program in a pod writes the reply. If it never ends, cloudcore waits for it and
			// carries out no request of any edge node meanwhile.
			return apierrors.NewMethodNotSupported(withSubresource, string(app.Verb))
		case app.Verb == metaserver.Get && subresource == "log":
			// Here too, and an older edge node stores the reply to a get as the object that it claims
			// to be. MetaServer reads logs on the node since v1.20.
			return apierrors.NewMethodNotSupported(withSubresource, string(app.Verb))
		}
	}

	switch app.Verb {
	case metaserver.Get, metaserver.List, metaserver.Watch:
		return nil
	}
	if ownGroups.Has(gvr.Group) {
		return apierrors.NewForbidden(resource, name,
			errors.New("only cloudcore writes the objects of this API group, requests from edge nodes may only read them"))
	}
	if app.Verb == metaserver.Create && name != "" && app.Subresource == "" {
		// The object would get the name in the body, whatever the path says.
		return apierrors.NewMethodNotSupported(resource, "create with a name in the path")
	}
	return nil
}
