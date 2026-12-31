# nodes-control golden masters (copy)

- From nodes-control-goservice's release `2026.1231.112740`, project `nodes`: the module
  `qits.wohlben.eu/nodes-control-golden-masters` at `v0.20261231.112740`.
- Only what this service calls: `listImagePins` (qits-5791), since qits-5958 `listNodes`, `listAgentPins`,
  `getNodeCleanup`, `listNodeImages` and `listNodeResources`, since qits-6056 `putContainer`,
  `getContainer`, `getContainerLogs` and `giveUpContainer`, and since qits-6063 `getBackup`. `wanted` below has each with its state.
- A copy, because no repository of the project qits may name a module of another project in `go.mod` or `go.sum` (qits-5163).
- nodes-control-goservice verifies this service's published pact in its own release.
- Refresh it by hand when this service's calls change. In this directory:

      M=$(cd /tmp && go mod download -json qits.wohlben.eu/nodes-control-golden-masters@<version> | jq -r .Dir)/golden-masters
      wanted='a-node-whose-mirror-its-agent-has-asked-by-an-admin listImagePins
      nodes-asked-by-an-admin listNodes
      nodes-asked-by-an-admin listAgentPins
      nodes-asked-by-an-admin getNodeCleanup
      a-node-with-managed-platform-objects-asked-by-an-admin listNodeImages
      a-node-with-unused-images-asked-by-an-admin getNodeCleanup
      the-resources-of-nodes-asked-by-an-agent-of-the-platform listNodeResources
      a-node-with-docker-asked-by-qits-orchestrator-for-a-directory-of-another-project putContainer
      a-running-container-asked-by-an-admin getContainer
      a-running-container-asked-by-an-admin giveUpContainer
      a-running-container-whose-node-answers-for-its-logs-asked-by-an-admin getContainerLogs
      a-docker-node-configured-as-backup-host-and-restore-test-node-asked-by-an-admin getBackup'
      jq --arg w "$wanted" '($w | split("\n") | map(ltrimstr("      ") | split(" "))) as $w | .states |= [.[] | .slug as $s | .operations |= map(select([$s, .operationId] as $x | any($w[]; . == $x))) | select(.operations != [])]' $M/index.json > golden-masters/index.json
      echo "$wanted" | while read -r s o; do mkdir -p golden-masters/$s; cat $M/$s/$o.json > golden-masters/$s/$o.json; done
