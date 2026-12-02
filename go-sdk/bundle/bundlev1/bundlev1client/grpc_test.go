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

package bundlev1client

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/apache/airflow/go-sdk/bundle/bundlev1"
	proto "github.com/apache/airflow/go-sdk/internal/protov1"
)

type requestCapturingClient struct {
	request *proto.Execute_Request
}

func (c *requestCapturingClient) GetMetadata(
	context.Context,
	*proto.GetMetadata_Request,
	...grpc.CallOption,
) (*proto.GetMetadata_Response, error) {
	return nil, nil
}

func (c *requestCapturingClient) Execute(
	_ context.Context,
	request *proto.Execute_Request,
	_ ...grpc.CallOption,
) (*proto.Execute_Response, error) {
	c.request = request
	return proto.Execute_Response_builder{}.Build(), nil
}

func TestExecuteTaskWorkloadForwardsStringOTelCarrier(t *testing.T) {
	carrier := map[string]any{
		"traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
		"tracestate":  "vendor=value",
		"ignored":     42,
	}
	captured := &requestCapturingClient{}
	client := GRPCClient{client: captured}

	err := client.ExecuteTaskWorkload(context.Background(), bundlev1.ExecuteTaskWorkload{
		Token: "token",
		TI: bundlev1.TaskInstance{
			ContextCarrier: &carrier,
			DagId:          "reproduction_dag",
			Id:             uuid.New(),
			RunId:          "run",
			TaskId:         "task",
			TryNumber:      1,
		},
		BundleInfo: bundlev1.BundleInfo{Name: "bundle"},
	})
	require.NoError(t, err)
	require.Equal(t, map[string]string{
		"traceparent": carrier["traceparent"].(string),
		"tracestate":  carrier["tracestate"].(string),
	}, captured.request.GetTask().GetTi().GetOtelContext())
}
