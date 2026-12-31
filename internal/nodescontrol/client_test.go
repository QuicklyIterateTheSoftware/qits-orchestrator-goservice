package nodescontrol

import (
	"context"
	"errors"
	"testing"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/peer"
)

func TestDockerFileSystemLongestPrefix(t *testing.T) {
	cases := []struct {
		name      string
		mounts    []FileSystemUsage
		wantMount string
		wantOK    bool
	}{
		{
			name: "prefers exact /var/lib/docker over /var and /",
			mounts: []FileSystemUsage{
				{MountPoint: "/", SizeBytes: 100, AvailableBytes: 50},
				{MountPoint: "/var", SizeBytes: 200, AvailableBytes: 100},
				{MountPoint: "/var/lib/docker", SizeBytes: 500, AvailableBytes: 400},
				{MountPoint: "/var/lib/docker-extra", SizeBytes: 900, AvailableBytes: 800},
			},
			wantMount: "/var/lib/docker",
			wantOK:    true,
		},
		{
			name: "prefers /var/lib over /var and /",
			mounts: []FileSystemUsage{
				{MountPoint: "/", SizeBytes: 100, AvailableBytes: 50},
				{MountPoint: "/var", SizeBytes: 200, AvailableBytes: 100},
				{MountPoint: "/var/lib", SizeBytes: 300, AvailableBytes: 250},
			},
			wantMount: "/var/lib",
			wantOK:    true,
		},
		{
			name: "falls back to / when no /var prefix mount",
			mounts: []FileSystemUsage{
				{MountPoint: "/boot/efi", SizeBytes: 50, AvailableBytes: 40},
				{MountPoint: "/", SizeBytes: 1000, AvailableBytes: 600},
				{MountPoint: "/home", SizeBytes: 2000, AvailableBytes: 1500},
			},
			wantMount: "/",
			wantOK:    true,
		},
		{
			name: "does not false-match sibling prefix /var/lib/doc",
			mounts: []FileSystemUsage{
				{MountPoint: "/var/lib/doc", SizeBytes: 900, AvailableBytes: 800},
				{MountPoint: "/", SizeBytes: 100, AvailableBytes: 50},
			},
			wantMount: "/",
			wantOK:    true,
		},
		{
			name:   "empty mounts",
			mounts: nil,
			wantOK: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := DockerFileSystem(NodeResources{FileSystems: tc.mounts})
			if ok != tc.wantOK {
				t.Fatalf("ok = %v, want %v", ok, tc.wantOK)
			}
			if ok && got.MountPoint != tc.wantMount {
				t.Fatalf("mountPoint = %q, want %q", got.MountPoint, tc.wantMount)
			}
		})
	}
}

func TestGetBackupAndErrors(t *testing.T) {
	status200 := 200
	status404 := 404
	bodyOK := `{"backupHost":{"nodeId":"n1","target":"ws-proof","url":"https://ws-proof.nodes.wohlben.eu/","path":"/srv/backup","state":"serving"},"restoreTestNodes":[{"nodeId":"n2","target":"qits-laptop","online":true,"dockerReady":true}]}`

	fake := &fakePeerClient{
		get: map[string]peer.Answer{
			BackupPath: {HTTPStatus: &status200, RawJSON: []byte(bodyOK)},
		},
	}
	client := NewClient(fake)
	got, err := client.GetBackup(context.Background())
	if err != nil {
		t.Fatalf("GetBackup: %v", err)
	}
	if got.BackupHost == nil || got.BackupHost.Target != "ws-proof" || got.BackupHost.URL != "https://ws-proof.nodes.wohlben.eu/" {
		t.Fatalf("unexpected backupHost: %+v", got.BackupHost)
	}
	if len(got.RestoreTestNodes) != 1 || got.RestoreTestNodes[0].Target != "qits-laptop" || !got.RestoreTestNodes[0].Online || !got.RestoreTestNodes[0].DockerReady {
		t.Fatalf("unexpected restoreTestNodes: %+v", got.RestoreTestNodes)
	}

	fake.get[BackupPath] = peer.Answer{HTTPStatus: &status404}
	if _, err := client.GetBackup(context.Background()); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound on 404, got %v", err)
	}
}

type fakePeerClient struct {
	peer.Client
	get map[string]peer.Answer
}

func (f *fakePeerClient) URL(_, p string) string { return "http://nodes-control:8080" + p }
func (f *fakePeerClient) Get(_ context.Context, _, p string) peer.Exchange {
	return peer.Exchange{
		Call:   peer.Call{Method: "GET", URL: f.URL(peer.TargetNodes, p)},
		Answer: f.get[p],
	}
}
