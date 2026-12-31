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
