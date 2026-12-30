package testkit

import (
	"fmt"
	"strings"
	"time"
)

// Node is one node as nodes-control answers of it. A nil time is null.
type Node struct {
	Name                                              string
	Docker                                            bool
	JoinedAt, LastContactAt, DockerReportedAt, Looked *time.Time
	// Images are the rows of its list, without the braces; Found how many images its last look found.
	Images []string
	Found  int
}

// NodeImage is a row of Node.Images.
func NodeImage(repository, tag, digest string) string {
	return fmt.Sprintf(`"id":%q,"repository":%q,"tag":%q,"digest":%q,"sizeBytes":1,"createdAt":"2026-01-01T00:00:00Z","containers":0`, digest, repository, tag, digest)
}

// ANode is a node that is there and has just listed its images.
func ANode(name string, images ...string) Node {
	now, joined := time.Now(), time.Now().Add(-30*24*time.Hour)
	return Node{Name: name, Docker: true, JoinedAt: &joined, LastContactAt: &now, DockerReportedAt: &now, Looked: &now, Images: images, Found: len(images)}
}

func jsonTime(t *time.Time) string {
	if t == nil {
		return "null"
	}
	return `"` + t.UTC().Format(time.RFC3339Nano) + `"`
}

// AnswerNodes has nodes-control answer with these nodes, each with the agent 2026.1230.24044.
func (f *FakePeers) AnswerNodes(nodes ...Node) {
	var rows, targets []string
	for _, n := range nodes {
		id := "id-of-" + n.Name
		rows = append(rows, fmt.Sprintf(`{"id":%q,"target":%q,"joinedAt":%s,"lastContactAt":%s,"capabilities":{"docker":%t,"dockerReportedAt":%s}}`,
			id, n.Name, jsonTime(n.JoinedAt), jsonTime(n.LastContactAt), n.Docker, jsonTime(n.DockerReportedAt)))
		targets = append(targets, fmt.Sprintf(`{"name":%q,"reason":"RUNNING"}`, n.Name))
		images := ""
		if len(n.Images) > 0 {
			images = "{" + strings.Join(n.Images, "},{") + "}"
		}
		f.Answer("/nodes/api/nodes/"+id+"/images", OkAnswer(`{"images":[`+images+`]}`))
		found := strings.TrimSuffix(strings.Repeat(`{"kind":"image"},`, n.Found), ",")
		f.Answer("/nodes/api/nodes/"+id+"/cleanup", OkAnswer(fmt.Sprintf(`{"lookedAt":%s,"found":[%s]}`, jsonTime(n.Looked), found)))
	}
	f.Answer("/nodes/api/nodes", OkAnswer("["+strings.Join(rows, ",")+"]"))
	f.Answer("/nodes/api/pins", OkAnswer(`{"generatedAt":"2026-12-30T04:00:00Z","pins":[{"image":"qits/nodes-control","version":"2026.1230.24044","targets":[`+strings.Join(targets, ",")+`]}]}`))
}
