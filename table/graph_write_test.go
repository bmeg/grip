package table_test

import (
	"context"
	"errors"
	"testing"

	"github.com/bmeg/grip/gdbi"
	griptable "github.com/bmeg/grip/table"
)

type writableFakeTable struct {
	graphFakeTable
	deleteErr error
}

func (f *writableFakeTable) Capabilities() griptable.Capabilities {
	return griptable.Capabilities{Readable: true, Writable: true}
}

func (f *writableFakeTable) PutRow(_ context.Context, collection string, row *griptable.Row) error {
	for i, old := range f.rows[collection] {
		if old.ID == row.ID {
			f.rows[collection][i] = row
			return nil
		}
	}
	f.rows[collection] = append(f.rows[collection], row)
	return nil
}

func (f *writableFakeTable) DeleteRow(_ context.Context, collection, id string) error {
	if f.deleteErr != nil {
		return f.deleteErr
	}
	for i, row := range f.rows[collection] {
		if row.ID == id {
			f.rows[collection] = append(f.rows[collection][:i:i], f.rows[collection][i+1:]...)
			return nil
		}
	}
	return griptable.ErrRowNotFound
}

var writableMapping = griptable.Mapping{
	Vertices: []griptable.VertexTable{{
		Collection: "nodes", Label: "Node", ID: "code", LabelField: "type", LabelValue: "node",
	}},
	Edges: []griptable.EdgeTable{{
		Collection: "links", Label: "link", Prefix: "link:", LabelField: "type", LabelValue: "link",
		From: griptable.Endpoint{Field: "from"}, To: griptable.Endpoint{Field: "to"},
	}},
}

func writableGraph(t *testing.T) (*writableFakeTable, *griptable.Graph) {
	t.Helper()
	node := func(id, code string) *griptable.Row {
		return &griptable.Row{ID: id, Data: map[string]interface{}{
			"code": code, "type": "node", "nested": map[string]interface{}{"list": []interface{}{"a"}},
		}}
	}
	link := func(id string) *griptable.Row {
		return &griptable.Row{ID: id, Data: map[string]interface{}{"from": "A", "to": "B", "type": "link"}}
	}
	driver := &writableFakeTable{graphFakeTable: graphFakeTable{
		collections: map[string]griptable.Collection{"nodes": {Name: "nodes"}, "links": {Name: "links"}},
		rows: map[string][]*griptable.Row{
			"nodes": {node("1", "A"), node("2", "B")},
			"links": {link("1"), link("2")},
		},
	}}
	return driver, reload(t, driver)
}

func reload(t *testing.T, driver griptable.TableDriver) *griptable.Graph {
	t.Helper()
	graph, err := griptable.NewGraph(context.Background(), driver, writableMapping)
	if err != nil {
		t.Fatal(err)
	}
	return graph
}

func outEdgeCount(graph *griptable.Graph, id string) int {
	req := make(chan gdbi.ElementLookup, 1)
	req <- gdbi.ElementLookup{ID: id}
	close(req)
	count := 0
	for range graph.GetOutEdgeChannel(context.Background(), req, false, false, nil) {
		count++
	}
	return count
}

func TestTableGraphDeepCopy(t *testing.T) {
	_, graph := writableGraph(t)
	nested := graph.GetVertex("A", true).Data["nested"].(map[string]interface{})
	nested["list"].([]interface{})[0] = "changed"
	nested = graph.GetVertex("A", true).Data["nested"].(map[string]interface{})
	if got := nested["list"].([]interface{})[0]; got != "a" {
		t.Fatalf("cached data was mutated: %v", got)
	}
}

func TestTableGraphMutationsSurviveReload(t *testing.T) {
	driver, graph := writableGraph(t)

	if err := graph.AddVertex([]*gdbi.Vertex{{ID: "A", Label: "Node", Data: map[string]interface{}{"v": "new"}}}); err != nil {
		t.Fatal(err)
	}
	edge := &gdbi.Edge{ID: "link:3", Label: "link", From: "A", To: "B"}
	if err := graph.AddEdge([]*gdbi.Edge{edge, edge}); err != nil {
		t.Fatal(err)
	}
	if count := outEdgeCount(graph, "A"); count != 3 {
		t.Fatalf("outgoing edges = %d", count)
	}
	graph = reload(t, driver)
	if len(driver.rows["nodes"]) != 2 || graph.GetVertex("A", true).Data["v"] != "new" || graph.GetEdge("link:3", false) == nil {
		t.Fatalf("mutations were not persisted: %v", driver.rows)
	}

	edge = &gdbi.Edge{ID: "link:3", Label: "link", From: "B", To: "A"}
	if err := graph.AddEdge([]*gdbi.Edge{edge}); err != nil {
		t.Fatal(err)
	}
	if outEdgeCount(graph, "A") != 2 || outEdgeCount(graph, "B") != 1 {
		t.Fatal("old adjacency records were not replaced")
	}

	if err := graph.AddEdge([]*gdbi.Edge{{ID: "3", Label: "link", From: "A", To: "B"}}); !errors.Is(err, griptable.ErrInvalidRequest) {
		t.Fatalf("AddEdge without prefix = %v", err)
	}
}

func TestTableGraphDeleteVertex(t *testing.T) {
	driver, graph := writableGraph(t)

	driver.deleteErr = errors.New("backend failure")
	if err := graph.DelVertex("A"); !errors.Is(err, driver.deleteErr) {
		t.Fatalf("DelVertex() = %v", err)
	}
	if err := graph.DelEdge("link:1"); !errors.Is(err, driver.deleteErr) {
		t.Fatalf("DelEdge() = %v", err)
	}
	if graph.GetVertex("A", false) == nil || outEdgeCount(graph, "A") != 2 {
		t.Fatal("cache changed after failed delete")
	}

	driver.deleteErr = nil
	if err := graph.DelVertex("A"); err != nil {
		t.Fatal(err)
	}
	if graph.GetEdge("link:1", false) != nil || outEdgeCount(graph, "A") != 0 {
		t.Fatal("incident edges remain")
	}
	if len(driver.rows["nodes"]) != 1 || driver.rows["nodes"][0].ID != "2" || len(driver.rows["links"]) != 0 {
		t.Fatalf("unexpected rows: %v", driver.rows)
	}
}

func prefixedGraph(t *testing.T) (*writableFakeTable, *griptable.Graph) {
	t.Helper()
	node := func(id, code string) *griptable.Row {
		return &griptable.Row{ID: id, Data: map[string]interface{}{
			"code": code, "type": "node", "nested": map[string]interface{}{"list": []interface{}{"a"}},
		}}
	}
	link := func(id string) *griptable.Row {
		return &griptable.Row{ID: id, Data: map[string]interface{}{"from": "A", "to": "B", "type": "link"}}
	}
	driver := &writableFakeTable{graphFakeTable: graphFakeTable{
		collections: map[string]griptable.Collection{"nodes": {Name: "nodes"}, "links": {Name: "links"}},
		rows: map[string][]*griptable.Row{
			"nodes": {node("1", "A"), node("2", "B")},
			"links": {link("1"), link("2")},
		},
	}}
	mapping := griptable.Mapping{
		Vertices: []griptable.VertexTable{{
			Collection: "nodes", Label: "Node", Prefix: "N:", ID: "code", LabelField: "type", LabelValue: "node",
		}},
		Edges: []griptable.EdgeTable{{
			Collection: "links", Label: "link", Prefix: "link:", LabelField: "type", LabelValue: "link",
			From: griptable.Endpoint{Field: "from", Prefix: "N:"}, To: griptable.Endpoint{Field: "to", Prefix: "N:"},
		}},
	}
	graph, err := griptable.NewGraph(context.Background(), driver, mapping)
	if err != nil {
		t.Fatal(err)
	}
	return driver, graph
}

func TestTableGraphVertexIDEqualsPrefix(t *testing.T) {
	_, graph := prefixedGraph(t)
	err := graph.AddVertex([]*gdbi.Vertex{{ID: "Node:", Label: "Node"}})
	if !errors.Is(err, griptable.ErrInvalidRequest) {
		t.Fatalf("AddVertex(ID equal to prefix) = %v", err)
	}
}

func TestTableGraphEndpointEqualsPrefix(t *testing.T) {
	_, graph := prefixedGraph(t)
	err := graph.AddEdge([]*gdbi.Edge{{ID: "link:9", Label: "link", From: "Node:", To: "Node:B"}})
	if !errors.Is(err, griptable.ErrInvalidRequest) {
		t.Fatalf("AddEdge(endpoint equal to prefix) = %v", err)
	}
}

func TestTableGraphAddVertexRowOwnership(t *testing.T) {
	driver, graph := prefixedGraph(t)

	// Row nodes.1 stores vertex N:A. A second mapping that resolves ID "N:A"
	// to the same row would overwrite A's persisted data while A stays cached.
	err := graph.AddVertex([]*gdbi.Vertex{{ID: "N:A", Label: "Other", Data: map[string]interface{}{"code": "X"}}})
	if !errors.Is(err, griptable.ErrInvalidRequest) {
		t.Fatalf("AddVertex with unmapped label = %v", err)
	}

	// With a second vertex mapping over the same collection, adding vertex
	// "O:A" under the new label resolves to code "A", whose row nodes.1
	// already stores vertex N:A.
	dual, err := griptable.NewGraph(context.Background(), driver, griptable.Mapping{
		Vertices: []griptable.VertexTable{
			{Collection: "nodes", Label: "Node", Prefix: "N:", ID: "code", LabelField: "type", LabelValue: "node"},
			{Collection: "nodes", Label: "Other", Prefix: "O:", ID: "code"},
		},
		Edges: []griptable.EdgeTable{{
			Collection: "links", Label: "link", Prefix: "link:", LabelField: "type", LabelValue: "link",
			From: griptable.Endpoint{Field: "from", Prefix: "N:"}, To: griptable.Endpoint{Field: "to", Prefix: "N:"},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	err = dual.AddVertex([]*gdbi.Vertex{{ID: "O:A", Label: "Other", Data: map[string]interface{}{"code": "A"}}})
	if !errors.Is(err, griptable.ErrUnsupported) {
		t.Fatalf("AddVertex over owned row = %v", err)
	}
	if got := dual.GetVertex("N:A", true); got == nil || got.Label != "Node" {
		t.Fatalf("vertex cache changed: %#v", got)
	}
	if driver.rows["nodes"][0].Data["code"] != "A" {
		t.Fatalf("row was overwritten: %v", driver.rows["nodes"][0])
	}
	if got := graph.GetVertex("N:A", true).Data["code"]; got != "A" {
		t.Fatalf("vertex N:A cache changed: %v", got)
	}
	if driver.rows["nodes"][0].Data["code"] != "A" {
		t.Fatalf("row was overwritten: %v", driver.rows["nodes"][0])
	}
}

func TestTableGraphAddVertexOntoEdgeRow(t *testing.T) {
	// Collection links stores both vertex rows (mapping Vertex, ID field
	// "from") and edge rows. Row x stores edge l:x with from=A; vertex r:A
	// resolves to the same row and must be refused.
	d := &writableFakeTable{graphFakeTable: graphFakeTable{
		collections: map[string]griptable.Collection{"links": {Name: "links"}},
		rows: map[string][]*griptable.Row{
			"links": {{ID: "x", Data: map[string]interface{}{"from": "A", "to": "B", "type": "link"}}},
		},
	}}
	g, err := griptable.NewGraph(context.Background(), d, griptable.Mapping{
		Vertices: []griptable.VertexTable{{Collection: "links", Label: "Vertex", Prefix: "r:", ID: "from"}},
		Edges: []griptable.EdgeTable{{
			Collection: "links", Label: "link", Prefix: "l:",
			From: griptable.Endpoint{Field: "from"}, To: griptable.Endpoint{Field: "to"},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if g.GetVertex("r:A", false) == nil || g.GetEdge("l:x", false) == nil {
		t.Fatal("fixture did not load both elements on row links.x")
	}
	err = g.AddVertex([]*gdbi.Vertex{{ID: "r:A", Label: "Vertex", Data: map[string]interface{}{"from": "A"}}})
	if !errors.Is(err, griptable.ErrUnsupported) {
		t.Fatalf("AddVertex onto edge row = %v", err)
	}
	if d.rows["links"][0].Data["to"] != "B" {
		t.Fatalf("edge row was overwritten: %v", d.rows["links"][0])
	}
}

func TestTableGraphDelSharedRowsRefused(t *testing.T) {
	// Row links.e1 stores vertex V:e1 (ID field "from" = e1) and edge l:e1.
	// Deleting either element must be refused because the other survives.
	d := &writableFakeTable{graphFakeTable: graphFakeTable{
		collections: map[string]griptable.Collection{"links": {Name: "links"}},
		rows: map[string][]*griptable.Row{
			"links": {
				{ID: "e1", Data: map[string]interface{}{"from": "e1", "to": "B", "type": "link"}},
				{ID: "e2", Data: map[string]interface{}{"from": "e2", "to": "B", "type": "link"}},
			},
		},
	}}
	g, err := griptable.NewGraph(context.Background(), d, griptable.Mapping{
		Vertices: []griptable.VertexTable{{Collection: "links", Label: "Vertex", Prefix: "V:", ID: "from"}},
		Edges: []griptable.EdgeTable{{
			Collection: "links", Label: "link", Prefix: "l:",
			From: griptable.Endpoint{Field: "from"}, To: griptable.Endpoint{Field: "to"},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := g.DelVertex("V:e1"); !errors.Is(err, griptable.ErrUnsupported) {
		t.Fatalf("DelVertex on shared row = %v", err)
	}
	if g.GetVertex("V:e1", false) == nil {
		t.Fatal("vertex vanished from cache despite refused delete")
	}
	if err := g.DelEdge("l:e1"); !errors.Is(err, griptable.ErrUnsupported) {
		t.Fatalf("DelEdge on shared row = %v", err)
	}
	if g.GetEdge("l:e1", false) == nil {
		t.Fatal("edge vanished from cache despite refused delete")
	}
	if len(d.rows["links"]) != 2 {
		t.Fatalf("backend rows changed: %v", d.rows["links"])
	}
}
