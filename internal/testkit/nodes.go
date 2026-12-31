package testkit

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"
)

// Node is one node as nodes-control answers of it. A nil time is null.
type Node struct {
	Name                                              string
	Docker                                            bool
	JoinedAt, LastContactAt, DockerReportedAt, Looked *time.Time
	// Images are the rows of its list, without the braces; Found the images that its last look found.
	Images, Found []string
	// Timed: its list has a time, as since nodes-154. A nil ListedAt is null: there is no list yet.
	Timed    bool
	ListedAt *time.Time
}

// NodeImage is a row of Node.Images referenced by one container.
func NodeImage(repository, tag, digest string) string {
	return fmt.Sprintf(`"id":%q,"repository":%q,"tag":%q,"digest":%q,"sizeBytes":1,"createdAt":"2026-01-01T00:00:00Z","containers":1`, digest, repository, tag, digest)
}

// UnusedNodeImage is a row of Node.Images cached on the node with no container referencing it.
func UnusedNodeImage(repository, tag, digest string) string {
	return fmt.Sprintf(`"id":%q,"repository":%q,"tag":%q,"digest":%q,"sizeBytes":1,"createdAt":"2026-01-01T00:00:00Z","containers":0`, digest, repository, tag, digest)
}

// ANode is a node that is there and has just listed its images.
func ANode(name string, images ...string) Node {
	now, joined := time.Now(), time.Now().Add(-30*24*time.Hour)
	return Node{Name: name, Docker: true, JoinedAt: &joined, LastContactAt: &now, DockerReportedAt: &now, Looked: &now, Images: images, Found: images}
}

func jsonTime(t *time.Time) string {
	if t == nil {
		return "null"
	}
	return `"` + t.UTC().Format(time.RFC3339Nano) + `"`
}

// AnswerNodes has nodes-control answer with these nodes, each with the agent 2026.1230.24044.
func (f *FakePeers) AnswerNodes(nodes ...Node) {
	var rows, targets, resources []string
	for _, n := range nodes {
		id := "id-of-" + n.Name
		rows = append(rows, fmt.Sprintf(`{"id":%q,"target":%q,"joinedAt":%s,"lastContactAt":%s,"capabilities":{"docker":%t,"dockerReportedAt":%s}}`,
			id, n.Name, jsonTime(n.JoinedAt), jsonTime(n.LastContactAt), n.Docker, jsonTime(n.DockerReportedAt)))
		targets = append(targets, fmt.Sprintf(`{"name":%q,"reason":"RUNNING"}`, n.Name))
		resources = append(resources, fmt.Sprintf(`{"target":%q,"state":"current","ageSeconds":5,"fileSystems":[{"mountPoint":"/","sizeBytes":250000000000,"availableBytes":138000000000}]}`, n.Name))
		images := ""
		if len(n.Images) > 0 {
			images = "{" + strings.Join(n.Images, "},{") + "}"
		}
		listed := ""
		if n.Timed {
			listed = `"lookedAt":` + jsonTime(n.ListedAt) + `,"removedAt":null,`
		}
		f.Answer("/nodes/api/nodes/"+id+"/images", OkAnswer(`{`+listed+`"images":[`+images+`]}`))
		found := ""
		for _, row := range n.Found {
			var i struct{ ID, Repository, Tag string }
			if err := json.Unmarshal([]byte("{"+row+"}"), &i); err != nil {
				panic(err)
			}
			name := i.Repository + ":" + i.Tag
			if i.Repository == "<none>" {
				name = i.ID
			}
			found += fmt.Sprintf(`,{"kind":"image","id":%q,"name":%q}`, i.ID, name)
		}
		f.Answer("/nodes/api/nodes/"+id+"/cleanup", OkAnswer(fmt.Sprintf(`{"lookedAt":%s,"found":[%s]}`, jsonTime(n.Looked), strings.TrimPrefix(found, ","))))
	}
	f.Answer("/nodes/api/nodes", OkAnswer("["+strings.Join(rows, ",")+"]"))
	f.Answer("/nodes/api/resources", OkAnswer("["+strings.Join(resources, ",")+"]"))
	f.Answer("/nodes/api/pins", OkAnswer(`{"generatedAt":"2026-12-30T04:00:00Z","pins":[{"image":"qits/nodes-control","version":"2026.1230.24044","targets":[`+strings.Join(targets, ",")+`]}]}`))
}
