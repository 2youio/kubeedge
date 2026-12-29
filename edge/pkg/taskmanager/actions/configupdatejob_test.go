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
	"github.com/kubeedge/kubeedge/pkg/util/keadmset"
)

func fakeKeadm(t *testing.T, script string) {
	dir := t.TempDir()
	assert.NoError(t, os.WriteFile(filepath.Join(dir, "keadm"), []byte("#!/bin/sh\n"+script+"\n"), 0700))
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
}

func TestUpdateConfigErrorHidesFields(t *testing.T) {
	fakeKeadm(t, "echo 'no such field' >&2\nexit 1")

	h := &configUpdateJobActionHandler{}
	for _, value := range []string{"s3cr3t", "abc;s3cr3t"} {
		specser := &cachedSpecSerializer{spec: &operationsv1alpha2.ConfigUpdateJobSpec{
			UpdateFields: map[string]string{"modules.eventBus.mqttPassword": value}}}
		err := h.updateConfig(context.Background(), "job", "node", specser).Error()
		assert.EqualError(t, err, "update config failed, err: exit status 1, output: no such field\n")
	}
}

func TestCheckConfigUpdateFields(t *testing.T) {
	const (
		bareComma = "the value of key has a comma outside double quotes and braces"
		bareSpace = "the value of key has a space outside double quotes and braces"
		unclosed  = "the value of key has an unclosed double quote or brace: close it, or update this field in a job of its own"
		hidden    = "the value of key has a comma and an equals sign after a double quote or brace inside it"
		badName   = "a field name has an equals sign, comma, double quote or brace"
	)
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
		{"unclosed quote", map[string]string{"key": `s3cr3t"b`, "heartbeat": "7"}, unclosed},
		{"unclosed brace", map[string]string{"key": "s3cr3t{b", "heartbeat": "7"}, unclosed},
		{"unclosed quote, only field", map[string]string{"key": `a"b`}, ""},
		{"unclosed quote and equals sign", map[string]string{"key": `a"b=`}, ""},
		{"field syntax after a quote", map[string]string{"key": `s3cr3t"b,c=d"e`}, hidden},
		{"quoted field syntax", map[string]string{"key": `"abc,def=ghi"`}, ""},
		{"quoted brace", map[string]string{"key": `"a{b"`, "heartbeat": "7"}, ""},
		{"space", map[string]string{"key": "s3cr3t b"}, bareSpace},
		{"space in single quotes", map[string]string{"key": "'s3cr3t b'"}, bareSpace},
		{"space in double quotes", map[string]string{"key": `"a b"`}, ""},
		{"space in a list", map[string]string{"key": "{a, b}"}, ""},
		{"spaces around", map[string]string{"key": " 7\n"}, ""},
		{"equals sign", map[string]string{"key": "czNjcjN0MQ=="}, ""},
		{"equals sign in the name", map[string]string{"key=s3cr3t": ""}, badName},
		{"comma in the name", map[string]string{"a,key": "7"}, badName},
	}
	fakeKeadm(t, "echo '"+keadmset.EqualsSignHelp+"'")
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

func TestCheckEqualsSignNeedsNewKeadm(t *testing.T) {
	cases := []struct {
		name   string
		script string
		value  string
		want   string
	}{
		{"old keadm", "echo 'Set values on the command line'", "s3cr3t=",
			"a value has an equals sign, which needs a newer keadm on the node"},
		{"help fails", "exit 1", "s3cr3t=", "failed to get the help of keadm config-update, err: exit status 1"},
		{"no equals sign", "exit 1", "abc", ""},
	}
	h := &configUpdateJobActionHandler{}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			fakeKeadm(t, c.script)
			specser := &cachedSpecSerializer{spec: &operationsv1alpha2.ConfigUpdateJobSpec{
				UpdateFields: map[string]string{"key": c.value}}}
			err := h.checkItems(context.Background(), "job", "node", specser).Error()
			if c.want == "" {
				assert.NoError(t, err)
				return
			}
			assert.EqualError(t, err, c.want)
		})
	}
}
