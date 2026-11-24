// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package worker

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"go.opentelemetry.io/otel/trace"
)

func TestExtractTraceContext(t *testing.T) {
	testCases := map[string]struct {
		carrier *map[string]any
		valid   bool
	}{
		"missing carrier": {},
		"empty carrier": {
			carrier: &map[string]any{},
		},
		"invalid carrier": {
			carrier: &map[string]any{"traceparent": "invalid"},
		},
		"non-string carrier value": {
			carrier: &map[string]any{"traceparent": 42},
		},
		"valid carrier": {
			carrier: &map[string]any{
				"traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
			},
			valid: true,
		},
	}

	for name, testCase := range testCases {
		t.Run(name, func(t *testing.T) {
			spanContext := trace.SpanContextFromContext(extractTraceContext(context.Background(), testCase.carrier))
			assert.Equal(t, testCase.valid, spanContext.IsValid())
			if testCase.valid {
				assert.True(t, spanContext.IsRemote())
			}
		})
	}
}
