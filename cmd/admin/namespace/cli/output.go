// Copyright 2023-2026 The Oxia Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package cli

import (
	"io"
	"strconv"

	"github.com/pkg/errors"

	"github.com/oxia-db/oxia-client-go/proto"
	"github.com/oxia-db/oxia/cmd/admin/commons"
)

func WriteNamespace(out io.Writer, format string, namespace *proto.Namespace) error {
	return writeNamespaceConfigOutput(out, format, namespace, []*proto.Namespace{namespace}, func() error {
		return writeNamespaceTable(out, []*proto.Namespace{namespace})
	})
}

func WriteNamespaces(out io.Writer, format string, namespaces []*proto.Namespace) error {
	return writeNamespaceConfigOutput(out, format, namespaces, namespaces, func() error {
		return writeNamespaceTable(out, namespaces)
	})
}

func WriteNamespaceView(out io.Writer, format string, namespace *proto.NamespaceView) error {
	return writeNamespaceViewOutput(out, format, namespace, []*proto.NamespaceView{namespace}, func() error {
		return writeNamespaceViewTable(out, []*proto.NamespaceView{namespace})
	})
}

func WriteNamespaceViews(out io.Writer, format string, namespaces []*proto.NamespaceView) error {
	return writeNamespaceViewOutput(out, format, namespaces, namespaces, func() error {
		return writeNamespaceViewTable(out, namespaces)
	})
}

func writeNamespaceConfigOutput(out io.Writer, format string, value any, namespaces []*proto.Namespace, writeTable func() error) error {
	for _, namespace := range namespaces {
		if namespace == nil {
			return errors.New("namespace must not be nil")
		}
	}
	return writeNamespaceOutput(out, format, value, writeTable)
}

func writeNamespaceViewOutput(out io.Writer, format string, value any, namespaces []*proto.NamespaceView, writeTable func() error) error {
	for _, namespace := range namespaces {
		if namespace == nil || namespace.GetNamespace() == nil {
			return errors.New("namespace must not be nil")
		}
	}
	return writeNamespaceOutput(out, format, value, writeTable)
}

func writeNamespaceOutput(out io.Writer, format string, value any, writeTable func() error) error {
	if err := commons.ValidateOutputFormat(format); err != nil {
		return err
	}
	if commons.NormalizeOutputFormat(format) == commons.OutputTable {
		return writeTable()
	}
	return commons.WriteStructuredOutput(out, format, value)
}

func writeNamespaceTable(out io.Writer, namespaces []*proto.Namespace) error {
	rows := make([][]string, 0, len(namespaces))
	for _, namespace := range namespaces {
		if namespace == nil {
			continue
		}
		rows = append(rows, namespaceRow(namespace))
	}
	return commons.WriteTable(out, namespaceTableHeader, rows)
}

func writeNamespaceViewTable(out io.Writer, namespaces []*proto.NamespaceView) error {
	rows := make([][]string, 0, len(namespaces))
	for _, view := range namespaces {
		if view == nil || view.GetNamespace() == nil {
			continue
		}
		rows = append(rows, namespaceRow(view.GetNamespace()))
	}
	return commons.WriteTable(out, namespaceTableHeader, rows)
}

var namespaceTableHeader = []string{"NAME", "INITIAL_SHARDS", "REPLICATION_FACTOR"}

func namespaceRow(namespace *proto.Namespace) []string {
	return []string{
		namespace.GetName(),
		strconv.FormatUint(uint64(namespace.GetInitialShardCount()), 10),
		strconv.FormatUint(uint64(namespace.GetReplicationFactor()), 10),
	}
}
