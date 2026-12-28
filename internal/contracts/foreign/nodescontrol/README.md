# nodes-control golden masters (copy)

- From nodes-control-goservice's release `2026.1228.214743`, project `nodes`: the module
  `qits.wohlben.eu/nodes-control-golden-masters` at `v0.20261228.214743`.
- Only what this service calls: `listImagePins`, in the state "a node whose mirror its agent has, asked by an admin" (qits-5791).
- A copy, because no repository of the project qits may name a module of another project in `go.mod` or `go.sum` (qits-5163).
- nodes-control-goservice verifies this service's published pact in its own release.
- Refresh it by hand when this service's calls change. In this directory:

      S=a-node-whose-mirror-its-agent-has-asked-by-an-admin
      M=$(cd /tmp && go mod download -json qits.wohlben.eu/nodes-control-golden-masters@<version> | jq -r .Dir)/golden-masters
      jq --arg s $S '.states |= [.[] | select(.slug == $s) | .operations |= map(select(.operationId == "listImagePins"))]' $M/index.json > golden-masters/index.json
      cat $M/$S/listImagePins.json > golden-masters/$S/listImagePins.json
