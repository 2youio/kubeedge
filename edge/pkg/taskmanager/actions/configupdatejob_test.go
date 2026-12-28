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

package actions

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"

	operationsv1alpha2 "github.com/kubeedge/api/apis/operations/v1alpha2"
)

func TestUpdateConfigErrorHidesFields(t *testing.T) {
	dir := t.TempDir()
	script := "#!/bin/sh\necho 'no such field' >&2\nexit 1\n"
	assert.NoError(t, os.WriteFile(filepath.Join(dir, "keadm"), []byte(script), 0700))
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))

	h := &configUpdateJobActionHandler{}
	for _, value := range []string{"s3cr3t", "abc;s3cr3t"} {
		specser := &cachedSpecSerializer{spec: &operationsv1alpha2.ConfigUpdateJobSpec{
			UpdateFields: map[string]string{"modules.eventBus.mqttPassword": value}}}
		err := h.updateConfig(context.Background(), "job", "node", specser).Error()
		assert.EqualError(t, err, "update config failed, err: exit status 1, output: no such field\n")
	}
}

func TestCheckConfigUpdateFields(t *testing.T) {
	const bareComma = "the value of key has a comma outside double quotes and braces"
	cases := []struct {
		name   string
		fields map[string]string
		want   string
	}{
		{"no fields", nil, "no fields to update"},
		{"plain", map[string]string{"key": "abc"}, ""},
		{"list", map[string]string{"key": "{1.1.1.1,2.2.2.2}"}, ""},
		{"double quotes", map[string]string{"key": `"abc,def"`}, ""},
		{"bare comma", map[string]string{"key": "abc,s3cr3t=ghi"}, bareComma},
		{"single quotes", map[string]string{"key": "'abc,s3cr3t'"}, bareComma},
		{"comma after a list", map[string]string{"key": "{a,b},s3cr3t"}, bareComma},
	}
	h := &configUpdateJobActionHandler{}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			specser := &cachedSpecSerializer{spec: &operationsv1alpha2.ConfigUpdateJobSpec{UpdateFields: c.fields}}
			err := h.checkItems(context.Background(), "job", "node", specser).Error()
			if c.want == "" {
				assert.NoError(t, err)
				return
			}
			assert.EqualError(t, err, c.want)
		})
	}
}
