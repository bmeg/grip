package table

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/bmeg/grip/engine/core"
	"github.com/bmeg/grip/gdbi"
	"github.com/bmeg/grip/gripql"
)

// Mapping describes how table collections become graph vertices and edges.
type Mapping struct {
	Vertices []VertexTable `json:"vertices"`
	Edges    []EdgeTable   `json:"edges"`
}

// VertexTable maps a collection to a vertex label.
type VertexTable struct {
	Collection string `json:"collection"`
	Label      string `json:"label"`
	Prefix     string `json:"prefix"`
	ID         string `json:"id"`
	LabelField string `json:"labelField,omitempty"`
	LabelValue string `json:"labelValue,omitempty"`
}

// EdgeTable maps a collection to a graph edge label. The ID of each edge is
// Prefix followed by the ID of its row, and must be unique within the graph.
type EdgeTable struct {
	Collection string   `json:"collection"`
	Label      string   `json:"label"`
	Prefix     string   `json:"prefix,omitempty"`
	From       Endpoint `json:"from"`
	To         Endpoint `json:"to"`
	LabelField string   `json:"labelField,omitempty"`
	LabelValue string   `json:"labelValue,omitempty"`
}

// Endpoint identifies an endpoint field and the prefix added to its value.
type Endpoint struct {
	Field  string `json:"field"`
	Prefix string `json:"prefix"`
}

// rowRef locates the backend row that stores a graph element.
type rowRef struct {
	collection string
	id         string
}

type vertexRecord struct {
	vertex gdbi.Vertex
	row    rowRef
}

type edgeRecord struct {
	edge gdbi.Edge
	row  rowRef
}

var _ gdbi.GraphInterface = (*Graph)(nil)

// Graph implements gdbi.GraphInterface over a TableDriver.
// It loads mapped rows once at construction and keeps an in-memory index for
// point lookups and adjacency. It is read-only unless the driver implements
// WriteTableDriver.
type Graph struct {
	driver  TableDriver
	mapping Mapping

	mu           sync.RWMutex
	vertices     map[string]*vertexRecord
	edges        map[string]*edgeRecord
	outEdges     map[string][]*edgeRecord
	inEdges      map[string][]*edgeRecord
	vertexLabels map[string]bool
	edgeLabels   map[string]bool
}

// NewGraph validates the mapping, scans mapped collections, and returns a
// table-backed gdbi.GraphInterface.
func NewGraph(ctx context.Context, driver TableDriver, mapping Mapping) (*Graph, error) {
	if driver == nil {
		return nil, fmt.Errorf("%w: table driver is nil", ErrInvalidRequest)
	}
	if !driver.Capabilities().Readable {
		return nil, fmt.Errorf("%w: table driver is not readable", ErrUnsupported)
	}
	if err := ValidateMapping(mapping); err != nil {
		return nil, err
	}

	g := &Graph{
		driver:       driver,
		mapping:      mapping,
		vertices:     map[string]*vertexRecord{},
		edges:        map[string]*edgeRecord{},
		outEdges:     map[string][]*edgeRecord{},
		inEdges:      map[string][]*edgeRecord{},
		vertexLabels: map[string]bool{},
		edgeLabels:   map[string]bool{},
	}

	// Cancel abandoned scans so backends can release them on early return.
	scanCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	for _, vt := range mapping.Vertices {
		stream, err := driver.Scan(scanCtx, vt.Collection, ScanOptions{})
		if err != nil {
			return nil, fmt.Errorf("scan vertex collection %q: %w", vt.Collection, err)
		}
		for result := range stream {
			if result.Err != nil {
				return nil, fmt.Errorf("scan vertex collection %q: %w", vt.Collection, result.Err)
			}
			if err := ValidateRow(result.Row); err != nil {
				return nil, err
			}
			if vt.LabelField != "" && textValue(result.Row.Data[vt.LabelField]) != vt.LabelValue {
				continue
			}
			key := textValue(result.Row.Data[vt.ID])
			if key == "" {
				key = result.Row.ID
			}
			if key == "" {
				return nil, fmt.Errorf("%w: vertex row %q has no ID field %q", ErrMalformedRow, result.Row.ID, vt.ID)
			}
			id := vt.Prefix + key
			if _, exists := g.vertices[id]; exists {
				return nil, fmt.Errorf("%w: duplicate vertex ID %q in collection %q, configure distinct vertex prefixes",
					ErrMalformedRow, id, vt.Collection)
			}
			g.vertices[id] = &vertexRecord{
				vertex: gdbi.Vertex{
					ID: id, Label: vt.Label, Data: cloneData(result.Row.Data), Loaded: true,
				},
				row: rowRef{collection: vt.Collection, id: result.Row.ID},
			}
			g.vertexLabels[vt.Label] = true
		}
	}

	for _, et := range mapping.Edges {
		stream, err := driver.Scan(scanCtx, et.Collection, ScanOptions{})
		if err != nil {
			return nil, fmt.Errorf("scan edge collection %q: %w", et.Collection, err)
		}
		for result := range stream {
			if result.Err != nil {
				return nil, fmt.Errorf("scan edge collection %q: %w", et.Collection, result.Err)
			}
			if err := ValidateRow(result.Row); err != nil {
				return nil, err
			}
			if et.LabelField != "" && textValue(result.Row.Data[et.LabelField]) != et.LabelValue {
				continue
			}
			fromValue := textValue(result.Row.Data[et.From.Field])
			toValue := textValue(result.Row.Data[et.To.Field])
			if fromValue == "" || toValue == "" {
				continue
			}
			fromID := et.From.Prefix + fromValue
			toID := et.To.Prefix + toValue
			id := et.Prefix + result.Row.ID
			if _, exists := g.edges[id]; exists {
				return nil, fmt.Errorf("%w: duplicate edge ID %q in collection %q, configure distinct edge prefixes",
					ErrMalformedRow, id, et.Collection)
			}
			rec := &edgeRecord{
				edge: gdbi.Edge{
					ID: id, Label: et.Label, From: fromID, To: toID,
					Data: cloneData(result.Row.Data), Loaded: true,
				},
				row: rowRef{collection: et.Collection, id: result.Row.ID},
			}
			g.indexEdge(rec)
			g.edgeLabels[et.Label] = true
		}
	}

	return g, ctx.Err()
}

// ValidateMapping verifies table graph mapping declarations.
func ValidateMapping(mapping Mapping) error {
	if len(mapping.Vertices) == 0 && len(mapping.Edges) == 0 {
		return fmt.Errorf("%w: table mapping has no vertices or edges", ErrInvalidRequest)
	}
	for _, vt := range mapping.Vertices {
		if vt.Collection == "" || vt.Label == "" || vt.ID == "" {
			return fmt.Errorf("%w: vertex mapping requires collection, label, and id", ErrInvalidRequest)
		}
		if (vt.LabelField == "") != (vt.LabelValue == "") {
			return fmt.Errorf("%w: vertex label field and value must be configured together", ErrInvalidRequest)
		}
	}
	for _, et := range mapping.Edges {
		if et.Collection == "" || et.Label == "" || et.From.Field == "" || et.To.Field == "" {
			return fmt.Errorf("%w: edge mapping requires collection, label, and endpoint fields", ErrInvalidRequest)
		}
		if (et.LabelField == "") != (et.LabelValue == "") {
			return fmt.Errorf("%w: edge label field and value must be configured together", ErrInvalidRequest)
		}
	}
	return nil
}

func textValue(value interface{}) string {
	switch v := value.(type) {
	case nil:
		return ""
	case string:
		return v
	case json.Number:
		return v.String()
	case float64:
		return strconv.FormatFloat(v, 'f', -1, 64)
	case float32:
		return strconv.FormatFloat(float64(v), 'f', -1, 32)
	case bool:
		return strconv.FormatBool(v)
	case int:
		return strconv.Itoa(v)
	case int64:
		return strconv.FormatInt(v, 10)
	case uint64:
		return strconv.FormatUint(v, 10)
	default:
		return fmt.Sprint(v)
	}
}

// cloneData deep copies row data, including nested maps and arrays.
func cloneData(data map[string]interface{}) map[string]interface{} {
	out := make(map[string]interface{}, len(data))
	for key, value := range data {
		out[key] = cloneValue(value)
	}
	return out
}

func cloneValue(value interface{}) interface{} {
	if value == nil {
		return nil
	}
	return cloneReflect(reflect.ValueOf(value)).Interface()
}

func cloneReflect(value reflect.Value) reflect.Value {
	switch value.Kind() {
	case reflect.Interface:
		if value.IsNil() {
			return value
		}
		out := reflect.New(value.Type()).Elem()
		out.Set(cloneReflect(value.Elem()))
		return out
	case reflect.Map:
		if value.IsNil() {
			return value
		}
		out := reflect.MakeMapWithSize(value.Type(), value.Len())
		for iter := value.MapRange(); iter.Next(); {
			out.SetMapIndex(iter.Key(), cloneReflect(iter.Value()))
		}
		return out
	case reflect.Slice:
		if value.IsNil() {
			return value
		}
		out := reflect.MakeSlice(value.Type(), value.Len(), value.Len())
		for i := 0; i < value.Len(); i++ {
			out.Index(i).Set(cloneReflect(value.Index(i)))
		}
		return out
	case reflect.Array:
		out := reflect.New(value.Type()).Elem()
		for i := 0; i < value.Len(); i++ {
			out.Index(i).Set(cloneReflect(value.Index(i)))
		}
		return out
	default:
		return value
	}
}

func (g *Graph) Compiler() gdbi.Compiler {
	return core.NewCompiler(g)
}

func (g *Graph) GetTimestamp() string {
	return "table"
}

func (g *Graph) GetVertex(key string, load bool) *gdbi.Vertex {
	g.mu.RLock()
	record, ok := g.vertices[key]
	g.mu.RUnlock()
	if !ok {
		return nil
	}
	vertex := record.vertex
	if !load {
		return &gdbi.Vertex{ID: vertex.ID, Label: vertex.Label, Loaded: false}
	}
	return &gdbi.Vertex{
		ID: vertex.ID, Label: vertex.Label, Data: cloneData(vertex.Data), Loaded: true,
	}
}

func (g *Graph) GetEdge(key string, load bool) *gdbi.Edge {
	g.mu.RLock()
	record, ok := g.edges[key]
	g.mu.RUnlock()
	if !ok {
		return nil
	}
	edge := record.edge
	if !load {
		return &gdbi.Edge{ID: edge.ID, Label: edge.Label, From: edge.From, To: edge.To, Loaded: false}
	}
	edge.Data = cloneData(edge.Data)
	return &edge
}

func (g *Graph) AddVertex(vertices []*gdbi.Vertex) error {
	writer, ok := g.driver.(WriteTableDriver)
	if !ok || !g.driver.Capabilities().Writable {
		return fmt.Errorf("%w: vertex mutation", ErrUnsupported)
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, vertex := range vertices {
		old := g.vertices[vertex.ID]
		preferred := ""
		if old != nil {
			preferred = old.row.collection
		}
		mapping, key, err := g.vertexMapping(vertex, preferred)
		if err != nil {
			return err
		}
		row := rowRef{collection: mapping.Collection, id: key}
		if old != nil && old.row.collection == mapping.Collection {
			row = old.row
		}
		// Rows stored by more than one graph element must never be overwritten
		// or deleted by a single-element operation: the extra copy would
		// survive in the backend and corrupt the graph on reload. Rebuild the
		// ownership map per element so earlier writes in the batch are seen.
		owners := g.rowOwners()
		otherCount := func(target rowRef) int {
			count := 0
			for _, owner := range owners[target] {
				if owner != "vertex "+vertex.ID {
					count++
				}
			}
			return count
		}
		if otherCount(row) > 0 {
			return fmt.Errorf("%w: vertex %q cannot use row %s.%s, shared with another graph element",
				ErrUnsupported, vertex.ID, row.collection, row.id)
		}
		if old != nil && old.row != row && otherCount(old.row) > 0 {
			return fmt.Errorf("%w: vertex %q cannot move off row %s.%s, shared with another graph element",
				ErrUnsupported, vertex.ID, old.row.collection, old.row.id)
		}
		data := cloneData(vertex.Data)
		data[mapping.ID] = key
		if mapping.LabelField != "" {
			data[mapping.LabelField] = mapping.LabelValue
		}
		if err := writer.PutRow(context.Background(), row.collection, &Row{
			ID: row.id, Data: data,
		}); err != nil {
			return err
		}
		if old != nil && old.row != row {
			if err := deleteRow(writer, old.row); err != nil {
				return err
			}
		}
		g.vertices[vertex.ID] = &vertexRecord{
			vertex: gdbi.Vertex{
				ID: vertex.ID, Label: vertex.Label, Data: cloneData(data), Loaded: true,
			},
			row: row,
		}
		g.vertexLabels[mapping.Label] = true
	}
	return nil
}

func (g *Graph) AddEdge(edges []*gdbi.Edge) error {
	writer, ok := g.driver.(WriteTableDriver)
	if !ok || !g.driver.Capabilities().Writable {
		return fmt.Errorf("%w: edge mutation", ErrUnsupported)
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, edge := range edges {
		old := g.edges[edge.ID]
		preferred := ""
		if old != nil {
			preferred = old.row.collection
		}
		mapping, err := g.edgeMapping(edge, preferred)
		if err != nil {
			return err
		}
		data := cloneData(edge.Data)
		data[mapping.From.Field] = strings.TrimPrefix(edge.From, mapping.From.Prefix)
		data[mapping.To.Field] = strings.TrimPrefix(edge.To, mapping.To.Prefix)
		if mapping.LabelField != "" {
			data[mapping.LabelField] = mapping.LabelValue
		}
		row := rowRef{collection: mapping.Collection, id: strings.TrimPrefix(edge.ID, mapping.Prefix)}
		// A repeated ID in one batch updates the same edge twice; count the
		// other elements that would use the row.
		otherCount := 0
		for _, owner := range g.rowOwners()[row] {
			if owner != "edge "+edge.ID {
				otherCount++
			}
		}
		if otherCount > 0 {
			return fmt.Errorf("%w: edge %q cannot use row %s.%s, shared with another graph element",
				ErrUnsupported, edge.ID, row.collection, row.id)
		}
		if err := writer.PutRow(context.Background(), row.collection, &Row{ID: row.id, Data: data}); err != nil {
			return err
		}
		if old != nil {
			// A repeated ID in one batch or a changed row location replaces
			// the previous record, including its adjacency entries.
			g.unindexEdge(old)
			if old.row != row {
				if err := deleteRow(writer, old.row); err != nil {
					return err
				}
			}
		}
		g.indexEdge(&edgeRecord{
			edge: gdbi.Edge{
				ID: edge.ID, Label: edge.Label, From: edge.From, To: edge.To,
				Data: cloneData(data), Loaded: true,
			},
			row: row,
		})
	}
	return nil
}

func (g *Graph) indexEdge(record *edgeRecord) {
	g.edges[record.edge.ID] = record
	g.outEdges[record.edge.From] = append(g.outEdges[record.edge.From], record)
	g.inEdges[record.edge.To] = append(g.inEdges[record.edge.To], record)
	g.edgeLabels[record.edge.Label] = true
}

func (g *Graph) unindexEdge(record *edgeRecord) {
	delete(g.edges, record.edge.ID)
	g.outEdges[record.edge.From] = removeEdge(g.outEdges[record.edge.From], record)
	g.inEdges[record.edge.To] = removeEdge(g.inEdges[record.edge.To], record)
}

// rowOwners maps every backend row referenced by a cached graph element to a
// description of the elements that use it. Rows shared by multiple elements
// must never be overwritten or deleted by a single-element operation.
func (g *Graph) rowOwners() map[rowRef][]string {
	owners := map[rowRef][]string{}
	for id := range g.vertices {
		row := g.vertices[id].row
		owners[row] = append(owners[row], "vertex "+id)
	}
	for id := range g.edges {
		row := g.edges[id].row
		owners[row] = append(owners[row], "edge "+id)
	}
	return owners
}

// vertexMapping selects the mapping for a vertex, favoring the collection that
// already stores it. The vertex ID must leave a nonempty suffix so the
// persisted row keeps a usable ID field.
func (g *Graph) vertexMapping(vertex *gdbi.Vertex, preferred string) (VertexTable, string, error) {
	var match *VertexTable
	for i := range g.mapping.Vertices {
		vt := &g.mapping.Vertices[i]
		if vt.Label != vertex.Label || !strings.HasPrefix(vertex.ID, vt.Prefix) {
			continue
		}
		if strings.TrimPrefix(vertex.ID, vt.Prefix) == "" {
			return VertexTable{}, "", fmt.Errorf("%w: vertex %q is empty after removing prefix %q",
				ErrInvalidRequest, vertex.ID, vt.Prefix)
		}
		if match == nil || vt.Collection == preferred {
			match = vt
		}
		if vt.Collection == preferred {
			break
		}
	}
	if match == nil {
		return VertexTable{}, "", fmt.Errorf("%w: no vertex mapping for %q", ErrInvalidRequest, vertex.ID)
	}
	return *match, strings.TrimPrefix(vertex.ID, match.Prefix), nil
}

// edgeMapping selects the mapping for an edge, favoring the collection that
// already stores it. The edge ID must carry the mapping prefix so that it is
// unchanged when the graph is reconstructed from rows, and endpoint values
// must leave a nonempty suffix so the persisted row keeps usable endpoints.
func (g *Graph) edgeMapping(edge *gdbi.Edge, preferred string) (*EdgeTable, error) {
	var match *EdgeTable
	for i := range g.mapping.Edges {
		mapping := &g.mapping.Edges[i]
		if mapping.Label != edge.Label ||
			!strings.HasPrefix(edge.ID, mapping.Prefix) || len(edge.ID) == len(mapping.Prefix) ||
			!strings.HasPrefix(edge.From, mapping.From.Prefix) ||
			!strings.HasPrefix(edge.To, mapping.To.Prefix) {
			continue
		}
		if strings.TrimPrefix(edge.From, mapping.From.Prefix) == "" ||
			strings.TrimPrefix(edge.To, mapping.To.Prefix) == "" {
			return nil, fmt.Errorf("%w: edge %q has an empty endpoint after removing its prefix",
				ErrInvalidRequest, edge.ID)
		}
		if mapping.Collection == preferred {
			return mapping, nil
		}
		if match == nil {
			match = mapping
		}
	}
	if match == nil {
		return nil, fmt.Errorf("%w: no edge mapping for %q with label %q", ErrInvalidRequest, edge.ID, edge.Label)
	}
	return match, nil
}

func (g *Graph) BulkAdd(stream <-chan *gdbi.GraphElement) error {
	for element := range stream {
		if element.Vertex != nil {
			if err := g.AddVertex([]*gdbi.Vertex{element.Vertex}); err != nil {
				return err
			}
		}
		if element.Edge != nil {
			if err := g.AddEdge([]*gdbi.Edge{element.Edge}); err != nil {
				return err
			}
		}
	}
	return nil
}

func (g *Graph) BulkDel(data *gdbi.DeleteData) error {
	for _, key := range data.Vertices {
		if err := g.DelVertex(key); err != nil {
			return err
		}
	}
	for _, key := range data.Edges {
		if err := g.DelEdge(key); err != nil {
			return err
		}
	}
	return nil
}

// DelVertex removes a vertex and its incident edges. The cache is only updated
// for rows the backend has deleted, so a failed call can be retried. Rows that
// also store another graph element are refused, because deleting them would
// destroy elements that remain in the cache.
func (g *Graph) DelVertex(key string) error {
	writer, writable := g.driver.(WriteTableDriver)
	if !writable || !g.driver.Capabilities().Writable {
		return fmt.Errorf("%w: vertex mutation", ErrUnsupported)
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	vertex, ok := g.vertices[key]
	if !ok {
		return nil
	}
	incident := append([]*edgeRecord(nil), g.outEdges[key]...)
	incident = append(incident, g.inEdges[key]...)
	rows := []rowRef{vertex.row}
	records := []*edgeRecord(nil)
	for _, record := range incident {
		// Self-loops are listed twice.
		if g.edges[record.edge.ID] != record {
			continue
		}
		rows = append(rows, record.row)
		records = append(records, record)
	}
	owners := g.rowOwners()
	for _, row := range rows {
		if len(owners[row]) > 1 {
			return fmt.Errorf("%w: deleting vertex %q: row %s.%s is shared with %s",
				ErrUnsupported, key, row.collection, row.id, strings.Join(owners[row], ", "))
		}
	}
	for i, record := range records {
		if err := deleteRow(writer, rows[i+1]); err != nil {
			return err
		}
		g.unindexEdge(record)
	}
	if err := deleteRow(writer, vertex.row); err != nil {
		return err
	}
	delete(g.vertices, key)
	return nil
}

// DelEdge removes an edge. Rows that also store another graph element are
// refused, because deleting them would destroy elements that remain in the
// cache.
func (g *Graph) DelEdge(key string) error {
	writer, writable := g.driver.(WriteTableDriver)
	if !writable || !g.driver.Capabilities().Writable {
		return fmt.Errorf("%w: edge mutation", ErrUnsupported)
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	record, ok := g.edges[key]
	if !ok {
		return nil
	}
	if owners := g.rowOwners()[record.row]; len(owners) > 1 {
		return fmt.Errorf("%w: deleting edge %q: row %s.%s is shared with %s",
			ErrUnsupported, key, record.row.collection, record.row.id, strings.Join(owners, ", "))
	}
	if err := deleteRow(writer, record.row); err != nil {
		return err
	}
	g.unindexEdge(record)
	return nil
}

// deleteRow deletes a row, treating a row that is already missing as deleted.
func deleteRow(writer WriteTableDriver, row rowRef) error {
	err := writer.DeleteRow(context.Background(), row.collection, row.id)
	if errors.Is(err, ErrRowNotFound) {
		return nil
	}
	return err
}

func removeEdge(edges []*edgeRecord, target *edgeRecord) []*edgeRecord {
	out := edges[:0]
	for _, edge := range edges {
		if edge != target {
			out = append(out, edge)
		}
	}
	return out
}

func (g *Graph) VertexLabelScan(ctx context.Context, label string) chan string {
	out := make(chan string)
	go func() {
		defer close(out)
		if ctx.Err() != nil {
			return
		}
		g.mu.RLock()
		ids := make([]string, 0)
		for id, record := range g.vertices {
			if label == "" || record.vertex.Label == label {
				ids = append(ids, id)
			}
		}
		g.mu.RUnlock()
		sort.Strings(ids)
		for _, id := range ids {
			if ctx.Err() != nil {
				return
			}
			select {
			case <-ctx.Done():
				return
			case out <- id:
			}
		}
	}()
	return out
}

func (g *Graph) ListVertexLabels() ([]string, error) {
	g.mu.RLock()
	defer g.mu.RUnlock()
	labels := make([]string, 0, len(g.vertexLabels))
	for label := range g.vertexLabels {
		labels = append(labels, label)
	}
	sort.Strings(labels)
	return labels, nil
}

func (g *Graph) ListEdgeLabels() ([]string, error) {
	g.mu.RLock()
	defer g.mu.RUnlock()
	labels := make([]string, 0, len(g.edgeLabels))
	for label := range g.edgeLabels {
		labels = append(labels, label)
	}
	sort.Strings(labels)
	return labels, nil
}

func (g *Graph) AddVertexIndex(string, string) error {
	return fmt.Errorf("%w: vertex index mutation", ErrUnsupported)
}

func (g *Graph) DeleteVertexIndex(string, string) error {
	return fmt.Errorf("%w: vertex index mutation", ErrUnsupported)
}

func (g *Graph) GetVertexIndexList() <-chan *gripql.IndexID {
	out := make(chan *gripql.IndexID)
	close(out)
	return out
}

func (g *Graph) GetVertexList(ctx context.Context, load bool) <-chan *gdbi.Vertex {
	out := make(chan *gdbi.Vertex)
	go func() {
		defer close(out)
		g.mu.RLock()
		vertices := make([]*gdbi.Vertex, 0, len(g.vertices))
		for _, record := range g.vertices {
			vertex := record.vertex
			if load {
				vertices = append(vertices, &gdbi.Vertex{
					ID: vertex.ID, Label: vertex.Label, Data: cloneData(vertex.Data), Loaded: true,
				})
			} else {
				vertices = append(vertices, &gdbi.Vertex{
					ID: vertex.ID, Label: vertex.Label, Loaded: false,
				})
			}
		}
		g.mu.RUnlock()
		sort.Slice(vertices, func(i, j int) bool { return vertices[i].ID < vertices[j].ID })
		for _, vertex := range vertices {
			select {
			case <-ctx.Done():
				return
			case out <- vertex:
			}
		}
	}()
	return out
}

func (g *Graph) GetVertexChannel(ctx context.Context, req chan gdbi.ElementLookup, load bool) chan gdbi.ElementLookup {
	out := make(chan gdbi.ElementLookup)
	go func() {
		defer close(out)
		for lookup := range req {
			if lookup.IsSignal() {
				sendLookup(ctx, out, lookup)
				continue
			}
			if lookup.ID == "" {
				continue
			}
			vertex := g.GetVertex(lookup.ID, load)
			if vertex == nil {
				continue
			}
			lookup.Vertex = vertex
			sendLookup(ctx, out, lookup)
		}
	}()
	return out
}

func sendLookup(ctx context.Context, out chan<- gdbi.ElementLookup, lookup gdbi.ElementLookup) bool {
	if ctx.Err() != nil {
		return false
	}
	select {
	case <-ctx.Done():
		return false
	case out <- lookup:
		return true
	}
}

func (g *Graph) GetOutChannel(ctx context.Context, req chan gdbi.ElementLookup, load bool, emitNull bool, edgeLabels []string) chan gdbi.ElementLookup {
	out := make(chan gdbi.ElementLookup)
	go func() {
		defer close(out)
		for lookup := range req {
			if lookup.IsSignal() {
				sendLookup(ctx, out, lookup)
				continue
			}
			found := false
			g.mu.RLock()
			edges := append([]*edgeRecord(nil), g.outEdges[lookup.ID]...)
			g.mu.RUnlock()
			for _, record := range edges {
				if len(edgeLabels) > 0 && !containsString(edgeLabels, record.edge.Label) {
					continue
				}
				vertex := g.GetVertex(record.edge.To, load)
				if vertex != nil {
					found = true
					next := lookup
					next.Vertex = vertex
					sendLookup(ctx, out, next)
				}
			}
			if emitNull && !found {
				next := lookup
				next.Vertex = nil
				sendLookup(ctx, out, next)
			}
		}
	}()
	return out
}

func (g *Graph) GetInChannel(ctx context.Context, req chan gdbi.ElementLookup, load bool, emitNull bool, edgeLabels []string) chan gdbi.ElementLookup {
	out := make(chan gdbi.ElementLookup)
	go func() {
		defer close(out)
		for lookup := range req {
			if lookup.IsSignal() {
				sendLookup(ctx, out, lookup)
				continue
			}
			found := false
			g.mu.RLock()
			edges := append([]*edgeRecord(nil), g.inEdges[lookup.ID]...)
			g.mu.RUnlock()
			for _, record := range edges {
				if len(edgeLabels) > 0 && !containsString(edgeLabels, record.edge.Label) {
					continue
				}
				vertex := g.GetVertex(record.edge.From, load)
				if vertex != nil {
					found = true
					next := lookup
					next.Vertex = vertex
					sendLookup(ctx, out, next)
				}
			}
			if emitNull && !found {
				next := lookup
				next.Vertex = nil
				sendLookup(ctx, out, next)
			}
		}
	}()
	return out
}

func (g *Graph) GetOutEdgeChannel(ctx context.Context, req chan gdbi.ElementLookup, load bool, emitNull bool, edgeLabels []string) chan gdbi.ElementLookup {
	out := make(chan gdbi.ElementLookup)
	go func() {
		defer close(out)
		for lookup := range req {
			if lookup.IsSignal() {
				sendLookup(ctx, out, lookup)
				continue
			}
			found := false
			g.mu.RLock()
			edges := append([]*edgeRecord(nil), g.outEdges[lookup.ID]...)
			g.mu.RUnlock()
			for _, record := range edges {
				if len(edgeLabels) > 0 && !containsString(edgeLabels, record.edge.Label) {
					continue
				}
				found = true
				next := lookup
				next.Edge = g.GetEdge(record.edge.ID, load)
				sendLookup(ctx, out, next)
			}
			if emitNull && !found {
				next := lookup
				next.Edge = nil
				sendLookup(ctx, out, next)
			}
		}
	}()
	return out
}

func (g *Graph) GetInEdgeChannel(ctx context.Context, req chan gdbi.ElementLookup, load bool, emitNull bool, edgeLabels []string) chan gdbi.ElementLookup {
	out := make(chan gdbi.ElementLookup)
	go func() {
		defer close(out)
		for lookup := range req {
			if lookup.IsSignal() {
				sendLookup(ctx, out, lookup)
				continue
			}
			found := false
			g.mu.RLock()
			edges := append([]*edgeRecord(nil), g.inEdges[lookup.ID]...)
			g.mu.RUnlock()
			for _, record := range edges {
				if len(edgeLabels) > 0 && !containsString(edgeLabels, record.edge.Label) {
					continue
				}
				found = true
				next := lookup
				next.Edge = g.GetEdge(record.edge.ID, load)
				sendLookup(ctx, out, next)
			}
			if emitNull && !found {
				next := lookup
				next.Edge = nil
				sendLookup(ctx, out, next)
			}
		}
	}()
	return out
}

func containsString(values []string, value string) bool {
	for _, candidate := range values {
		if candidate == value {
			return true
		}
	}
	return false
}
