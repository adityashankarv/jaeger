// Copyright (c) 2026 The Jaeger Authors.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"context"
	"errors"
	"iter"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"

	expression "github.com/jaegertracing/jaeger-idl/query/expression/v1"
	"github.com/jaegertracing/jaeger/internal/storage/v2/api/tracestore"
)

// fakeSpanFinder serves pages of spans, one page per search, and records the queries it saw.
type fakeSpanFinder struct {
	pages   [][]ptrace.Traces
	err     error
	queries []tracestore.SpanQueryParams
}

func (f *fakeSpanFinder) FindSpans(_ context.Context, query tracestore.SpanQueryParams) iter.Seq2[tracestore.PageChunk[ptrace.Traces], error] {
	f.queries = append(f.queries, query)
	return func(yield func(tracestore.PageChunk[ptrace.Traces], error) bool) {
		if f.err != nil {
			yield(tracestore.PageChunk[ptrace.Traces]{}, f.err)
			return
		}
		index := 0
		if query.Pagination.PageToken != "" {
			index = 1
		}
		// Only the final chunk of a page carries the token of the next page.
		for i, spans := range f.pages[index] {
			chunk := tracestore.PageChunk[ptrace.Traces]{Results: spans}
			if i == len(f.pages[index])-1 && index == 0 && len(f.pages) > 1 {
				chunk.NextPageToken = "page-2"
			}
			if !yield(chunk, nil) {
				return
			}
		}
	}
}

// spanTraces returns one span per entry of traceIDs, each under a resource named service.
func spanTraces(service string, traceIDs ...pcommon.TraceID) ptrace.Traces {
	traces := ptrace.NewTraces()
	rs := traces.ResourceSpans().AppendEmpty()
	rs.Resource().Attributes().PutStr("service.name", service)
	ss := rs.ScopeSpans().AppendEmpty()
	for i, id := range traceIDs {
		span := ss.Spans().AppendEmpty()
		span.SetTraceID(id)
		span.SetSpanID(pcommon.SpanID([8]byte{byte(i + 1), 1}))
		span.SetName(service)
	}
	return traces
}

func TestFindTraceParamsBySpansFollowsEveryPage(t *testing.T) {
	a := pcommon.TraceID([16]byte{1})
	b := pcommon.TraceID([16]byte{2})
	// Trace a has a span on each page, and trace b has its only span on the first page.
	finder := &fakeSpanFinder{pages: [][]ptrace.Traces{
		{spanTraces("svc", a, b)},
		{spanTraces("svc", a)},
	}}
	query := tracestore.TraceQueryParams{
		ServiceName:  "svc",
		StartTimeMin: time.Unix(0, 1),
		StartTimeMax: time.Unix(0, 2),
	}

	ids, err := findTraceParamsBySpans(context.Background(), finder, query)
	require.NoError(t, err)
	assert.Equal(t, []tracestore.GetTraceParams{{TraceID: a}, {TraceID: b}}, ids, "each trace ID is returned once, in search order")

	require.Len(t, finder.queries, 2)
	assert.Equal(t, tracestore.PageToken(""), finder.queries[0].Pagination.PageToken)
	assert.Equal(t, tracestore.PageToken("page-2"), finder.queries[1].Pagination.PageToken)
	assert.Equal(t, tracestore.MaxPageSize, finder.queries[0].Pagination.PageSize)
	assert.Equal(t, query.StartTimeMin, finder.queries[0].StartTimeMin)
	assert.Equal(t, query.StartTimeMax, finder.queries[0].StartTimeMax)
	require.NotNil(t, finder.queries[0].Filter, "the service name becomes a span filter")
}

func TestFindTraceParamsBySpansDeduplicatesWithinAPage(t *testing.T) {
	a := pcommon.TraceID([16]byte{1})
	finder := &fakeSpanFinder{pages: [][]ptrace.Traces{{spanTraces("svc", a, a, a)}}}
	query := tracestore.TraceQueryParams{ServiceName: "svc", Attributes: pcommon.NewMap()}

	ids, err := findTraceParamsBySpans(context.Background(), finder, query)
	require.NoError(t, err)
	assert.Equal(t, []tracestore.GetTraceParams{{TraceID: a}}, ids)
}

func TestFindTraceParamsBySpansEmpty(t *testing.T) {
	finder := &fakeSpanFinder{pages: [][]ptrace.Traces{{}}}
	query := tracestore.TraceQueryParams{Attributes: pcommon.NewMap()}

	ids, err := findTraceParamsBySpans(context.Background(), finder, query)
	require.NoError(t, err)
	assert.Empty(t, ids)
	require.Len(t, finder.queries, 1)
	assert.Nil(t, finder.queries[0].Filter)
}

func TestFindTraceParamsBySpansStopsOnError(t *testing.T) {
	finder := &fakeSpanFinder{err: errors.New("search failed")}
	query := tracestore.TraceQueryParams{ServiceName: "svc", Attributes: pcommon.NewMap()}

	ids, err := findTraceParamsBySpans(context.Background(), finder, query)
	require.ErrorContains(t, err, "search failed")
	assert.Nil(t, ids)
}

func TestFindTraceParamsBySpansRejectsInvalidFilter(t *testing.T) {
	finder := &fakeSpanFinder{}
	// An and with fewer than two arguments fails ValidateFilter, so the search is never sent.
	query := tracestore.TraceQueryParams{
		Attributes: pcommon.NewMap(),
		Filter:     &expression.Call{Op: expression.OpAnd, Args: nil},
	}
	_, err := findTraceParamsBySpans(context.Background(), finder, query)
	require.Error(t, err)
	assert.Empty(t, finder.queries)
}
