package backup

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/config"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/peer"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/store"
)

// Process is the daily backup TechnicalProcess (qits-6000).
type Process struct {
	Config config.BackupConfig
	Store  *store.BackupStore
	Runner Runner
	Now    func() time.Time

	grantsMu sync.Mutex
	grants   map[string]map[string]DatabaseAccessGrant // runID -> environmentName -> grant
}

// New creates a backup Process.
func New(cfg config.BackupConfig, backupStore *store.BackupStore, runner Runner) *Process {
	if runner == nil {
		runner = NewExecRunner(cfg, config.RestoreTestConfig{})
	}
	return &Process{
		Config: cfg,
		Store:  backupStore,
		Runner: runner,
		Now:    func() time.Time { return time.Now().UTC() },
		grants: make(map[string]map[string]DatabaseAccessGrant),
	}
}

func (p *Process) Kind() string { return Kind }
func (p *Process) Name() string { return "Backup" }
func (p *Process) Description() string {
	return "Resolves deployed backup declarations, streams uncompressed PostgreSQL dumps and per-directory file snapshots into restic (with qits-githost repack-pause leases), runs safe retention clean-up, and records backup sizes."
}
func (p *Process) DryRunnable() bool    { return true }
func (p *Process) AgentStartable() bool { return false }

func (p *Process) now() time.Time {
	if p.Now != nil {
		return p.Now().UTC()
	}
	return time.Now().UTC()
}

func (p *Process) storeGrant(runID string, g DatabaseAccessGrant) {
	p.grantsMu.Lock()
	defer p.grantsMu.Unlock()
	if p.grants == nil {
		p.grants = make(map[string]map[string]DatabaseAccessGrant)
	}
	byEnv := p.grants[runID]
	if byEnv == nil {
		byEnv = make(map[string]DatabaseAccessGrant)
		p.grants[runID] = byEnv
	}
	byEnv[g.EnvironmentName] = g
}

func (p *Process) getGrants(runID string) map[string]DatabaseAccessGrant {
	p.grantsMu.Lock()
	defer p.grantsMu.Unlock()
	byEnv := p.grants[runID]
	if len(byEnv) == 0 {
		return nil
	}
	out := make(map[string]DatabaseAccessGrant, len(byEnv))
	for k, v := range byEnv {
		out[k] = v
	}
	return out
}

func (p *Process) clearGrants(runID string) {
	p.grantsMu.Lock()
	defer p.grantsMu.Unlock()
	delete(p.grants, runID)
}

// Steps returns the ordered DAG of the backup process.
func (p *Process) Steps() []process.StepDefinition {
	return []process.StepDefinition{
		{
			ID:     StepPlan,
			Name:   "Resolve backup plan",
			Target: peer.TargetDeployments,
			Body:   p.stepPlan,
		},
		{
			ID:        StepDBAccess,
			Name:      "Request read-only database access and sizes",
			Target:    peer.TargetDeployments,
			DependsOn: []string{StepPlan},
			Body:      p.stepDBAccess,
		},
		{
			ID:        StepDBDump,
			Name:      "Dump databases into restic",
			Target:    peer.TargetBackup,
			DependsOn: []string{StepPlan, StepDBAccess},
			Body:      p.stepDBDump,
		},
		{
			ID:        StepFilesBackup,
			Name:      "Snapshot component directories into restic",
			Target:    peer.TargetBackup,
			DependsOn: []string{StepPlan, StepDBDump},
			Body:      p.stepFilesBackup,
		},
		{
			ID:        StepCleanup,
			Name:      "Safe retention clean-up",
			Target:    peer.TargetBackup,
			DependsOn: []string{StepPlan, StepDBDump, StepFilesBackup},
			Body:      p.stepCleanup,
		},
		{
			ID:        StepStats,
			Name:      "Measure backup repository size",
			Target:    peer.TargetBackup,
			DependsOn: []string{StepPlan, StepDBDump, StepFilesBackup, StepCleanup},
			Body:      p.stepStats,
		},
		{
			ID:        StepDBRevoke,
			Name:      "Revoke ephemeral database access",
			Target:    peer.TargetDeployments,
			DependsOn: []string{StepPlan},
			Body:      p.stepDBRevoke,
		},
	}
}

func (p *Process) stepPlan(ctx context.Context, rc *process.RunContext) process.StepResult {
	ex := rc.Peers.Get(ctx, peer.TargetDeployments, PlanPath)
	res := process.Of(ex, func(ans peer.Answer) string {
		var plan Plan
		if err := json.Unmarshal(ans.RawJSON, &plan); err != nil {
			return fmt.Sprintf("plan unreadable: %v", err)
		}
		dbs, dirs := 0, 0
		for _, c := range plan.Components {
			for _, d := range c.Databases {
				if d.BackedUp {
					dbs++
				}
			}
			for _, d := range c.Directories {
				if d.BackedUp {
					dirs++
				}
			}
		}
		return fmt.Sprintf("%d components (%d backed-up databases, %d backed-up directories)", len(plan.Components), dbs, dirs)
	})
	if res.Status != process.StatusSucceeded {
		return res
	}
	var plan Plan
	if err := json.Unmarshal(ex.Answer.RawJSON, &plan); err != nil {
		return process.Refused(fmt.Sprintf("decode backup plan: %v", err))
	}
	if p.Store != nil {
		if err := p.persistPlan(ctx, plan); err != nil {
			return process.Refused(fmt.Sprintf("persist backup plan: %v", err))
		}
	}
	return res
}

func (p *Process) persistPlan(ctx context.Context, plan Plan) error {
	now := p.now()
	components := make([]store.PlanComponent, 0, len(plan.Components))
	for _, c := range plan.Components {
		pc := store.PlanComponent{
			Component: store.UpsertBackupComponentParams{
				ProjectSlug:          c.ProjectSlug,
				Component:            c.Component,
				RepositoryName:       c.RepositoryName,
				ApplicationName:      c.ApplicationName,
				EnvironmentName:      c.EnvironmentName,
				Version:              c.Version,
				CommitSha:            c.CommitSHA,
				Variant:              c.Variant,
				Node:                 c.Node,
				BackedUp:             c.BackedUp,
				Source:               c.Source,
				Reason:               c.Reason,
				NothingToBackUp:      c.NothingToBackUp,
				LatestReleaseDiffers: c.LatestReleaseDiffers,
				LatestVersion:        c.LatestVersion,
				DeclarationError:     c.DeclarationError,
				PlanUpdatedAt:        now,
			},
		}
		for _, dbPlan := range c.Databases {
			resName := dbPlan.ResourceName
			excluded := make([]store.BackupExcludedTable, 0, len(dbPlan.ExcludedTables))
			for _, ex := range dbPlan.ExcludedTables {
				schema := ex.Schema
				if schema == "" {
					schema = "public"
				}
				excluded = append(excluded, store.BackupExcludedTable{
					Schema: schema,
					Table:  ex.Table,
					Reason: ex.Reason,
				})
			}
			rawEx, _ := json.Marshal(excluded)
			var cDaily, cWeekly, cMonthly, cYearly *int32
			if dbPlan.Copies != nil {
				cDaily = dbPlan.Copies.Daily
				cWeekly = dbPlan.Copies.Weekly
				cMonthly = dbPlan.Copies.Monthly
				cYearly = dbPlan.Copies.Yearly
			}
			pc.Items = append(pc.Items, store.UpsertBackupItemParams{
				ProjectSlug:    c.ProjectSlug,
				Component:      c.Component,
				Kind:           ItemKindDatabase,
				Name:           dbPlan.Database,
				ResourceName:   &resName,
				Node:           c.Node,
				BackedUp:       dbPlan.BackedUp,
				Source:         dbPlan.Source,
				Reason:         dbPlan.Reason,
				CopiesDaily:    cDaily,
				CopiesWeekly:   cWeekly,
				CopiesMonthly:  cMonthly,
				CopiesYearly:   cYearly,
				ExcludedTables: rawEx,
			})
		}
		for _, dirPlan := range c.Directories {
			cPath := dirPlan.ContainerPath
			hPath := dirPlan.HostPath
			var cDaily, cWeekly, cMonthly, cYearly *int32
			if dirPlan.Copies != nil {
				cDaily = dirPlan.Copies.Daily
				cWeekly = dirPlan.Copies.Weekly
				cMonthly = dirPlan.Copies.Monthly
				cYearly = dirPlan.Copies.Yearly
			}
			pc.Items = append(pc.Items, store.UpsertBackupItemParams{
				ProjectSlug:    c.ProjectSlug,
				Component:      c.Component,
				Kind:           ItemKindDirectory,
				Name:           dirPlan.Name,
				ContainerPath:  &cPath,
				HostPath:       &hPath,
				Node:           dirPlan.Node,
				BackedUp:       dirPlan.BackedUp,
				Source:         dirPlan.Source,
				Reason:         dirPlan.Reason,
				CopiesDaily:    cDaily,
				CopiesWeekly:   cWeekly,
				CopiesMonthly:  cMonthly,
				CopiesYearly:   cYearly,
				ExcludedTables: []byte("[]"),
			})
		}
		components = append(components, pc)
	}
	return p.Store.SyncPlan(ctx, components, now)
}

func (p *Process) stepDBAccess(ctx context.Context, rc *process.RunContext) process.StepResult {
	plan, err := readPlanFromContext(rc)
	if err != nil {
		return process.Refused(err.Error())
	}

	// Group backed-up databases by environmentName.
	byEnv := make(map[string][]DatabaseAccessItem)
	seenByEnv := make(map[string]map[string]bool)
	// Map dbName -> (component, dbPlan) for persisting sizes.
	type dbOwner struct {
		project   string
		component string
		plan      DatabasePlan
	}
	owners := make(map[string][]dbOwner)

	for _, c := range plan.Components {
		if !c.BackedUp {
			continue
		}
		env := c.EnvironmentName
		for _, d := range c.Databases {
			if !d.BackedUp || d.Database == "" {
				continue
			}
			if seenByEnv[env] == nil {
				seenByEnv[env] = make(map[string]bool)
			}
			owners[d.Database] = append(owners[d.Database], dbOwner{
				project:   c.ProjectSlug,
				component: c.Component,
				plan:      d,
			})
			if seenByEnv[env][d.Database] {
				continue
			}
			seenByEnv[env][d.Database] = true
			refs := make([]TableRef, 0, len(d.ExcludedTables))
			for _, ex := range d.ExcludedTables {
				var sch *string
				if ex.Schema != "" {
					s := ex.Schema
					sch = &s
				}
				refs = append(refs, TableRef{Schema: sch, Table: ex.Table})
			}
			byEnv[env] = append(byEnv[env], DatabaseAccessItem{
				Database:       d.Database,
				ExcludedTables: refs,
			})
		}
	}

	if len(byEnv) == 0 {
		return process.Skipped("no backed-up databases in plan")
	}

	envs := make([]string, 0, len(byEnv))
	for env := range byEnv {
		envs = append(envs, env)
	}
	sort.Strings(envs)

	ttl := int32(p.Config.GrantTTL.Seconds())
	if ttl <= 0 {
		ttl = 3600
	}

	var lastCall *peer.Call
	var lastAns *peer.Answer
	redactedGrants := make([]DatabaseAccessGrant, 0, len(envs))
	totalDBs := 0
	var totalBytes int64

	for _, env := range envs {
		items := byEnv[env]
		sort.Slice(items, func(i, j int) bool { return items[i].Database < items[j].Database })
		reqObj := DatabaseAccessRequest{
			Databases:  items,
			TTLSeconds: &ttl,
		}
		if env != "" {
			e := env
			reqObj.EnvironmentName = &e
		}
		rawReq, err := json.Marshal(reqObj)
		if err != nil {
			return process.Refused(fmt.Sprintf("marshal database-access request: %v", err))
		}
		bodyStr := string(rawReq)
		ex := rc.Peers.Post(ctx, peer.TargetDeployments, DatabaseAccessPath, &bodyStr)
		call := ex.Call
		ans := ex.Answer
		lastCall = &call
		lastAns = &ans
		if ans.Error != nil {
			e := *ans.Error
			return process.StepResult{Status: process.StatusFailed, Call: lastCall, Answer: lastAns, Error: &e, Interrupted: ans.Interrupted}
		}
		if !ans.OK() {
			status := 0
			if ans.HTTPStatus != nil {
				status = *ans.HTTPStatus
			}
			e := fmt.Sprintf("%s answered %d", call.URL, status)
			return process.StepResult{Status: process.StatusFailed, Call: lastCall, Answer: lastAns, Error: &e}
		}
		var grant DatabaseAccessGrant
		if err := json.Unmarshal(ans.RawJSON, &grant); err != nil {
			return process.Refused(fmt.Sprintf("decode database-access grant: %v", err))
		}
		p.storeGrant(rc.RunID, grant)
		redacted := grant
		redacted.Password = "<redacted>"
		redactedGrants = append(redactedGrants, redacted)

		for _, dbSz := range grant.Databases {
			totalDBs++
			totalBytes += dbSz.SizeBytes
			if p.Store == nil {
				continue
			}
			sizeByTable := make(map[string]int64, len(dbSz.ExcludedTables))
			for _, ts := range dbSz.ExcludedTables {
				sch := ts.Schema
				if sch == "" {
					sch = "public"
				}
				sizeByTable[sch+"."+ts.Table] = ts.SizeBytes
			}
			for _, o := range owners[dbSz.Database] {
				excluded := make([]store.BackupExcludedTable, 0, len(o.plan.ExcludedTables))
				for _, exT := range o.plan.ExcludedTables {
					sch := exT.Schema
					if sch == "" {
						sch = "public"
					}
					excluded = append(excluded, store.BackupExcludedTable{
						Schema:    sch,
						Table:     exT.Table,
						Reason:    exT.Reason,
						SizeBytes: sizeByTable[sch+"."+exT.Table],
					})
				}
				_ = p.Store.UpdateItemDataSize(ctx, o.project, o.component, ItemKindDatabase, dbSz.Database, dbSz.SizeBytes, excluded)
			}
		}
	}

	rawRedacted, _ := json.Marshal(map[string]any{"grants": redactedGrants})
	redactedStr := string(rawRedacted)
	status201 := 201
	summary := fmt.Sprintf("granted read-only access to %d databases (%d bytes) across %d environment(s)", totalDBs, totalBytes, len(envs))
	return process.StepResult{
		Status: process.StatusSucceeded,
		Call:   lastCall,
		Answer: &peer.Answer{
			HTTPStatus: &status201,
			Body:       &redactedStr,
			RawJSON:    rawRedacted,
		},
		Summary: &summary,
	}
}

func (p *Process) displayRepository(ctx context.Context) string {
	if resolver, ok := p.Runner.(RepositoryResolver); ok {
		if repo, err := resolver.ResolveRepository(ctx); err == nil && strings.TrimSpace(repo) != "" {
			return RedactRepositoryURL(repo)
		}
	}
	return RedactRepositoryURL(p.Config.Repository)
}

func (p *Process) stepDBDump(ctx context.Context, rc *process.RunContext) process.StepResult {
	plan, err := readPlanFromContext(rc)
	if err != nil {
		return process.Refused(err.Error())
	}

	type dumpTarget struct {
		comp ComponentPlan
		db   DatabasePlan
	}
	var targets []dumpTarget
	for _, c := range plan.Components {
		if !c.BackedUp {
			continue
		}
		for _, d := range c.Databases {
			if d.BackedUp && d.Database != "" {
				targets = append(targets, dumpTarget{comp: c, db: d})
			}
		}
	}
	if len(targets) == 0 {
		return process.Skipped("no backed-up databases in plan")
	}

	if rc.DryRun {
		names := make([]string, 0, len(targets))
		for _, t := range targets {
			names = append(names, fmt.Sprintf("%s/%s:%s", t.comp.ProjectSlug, t.comp.Component, t.db.Database))
		}
		repo := p.displayRepository(ctx)
		summary := fmt.Sprintf("dry run: would dump %d database(s) into %s (%s)", len(targets), repo, strings.Join(names, ", "))
		return jsonStepResult(process.StatusSucceeded, summary, map[string]any{
			"dryRun":     true,
			"repository": repo,
			"databases":  names,
		}, nil)
	}

	if err := p.Runner.EnsureRepository(ctx); err != nil {
		return process.Refused(fmt.Sprintf("ensure restic repository: %v", err))
	}

	grants := p.getGrants(rc.RunID)
	dumped := 0
	var failures []string
	compFailed := make(map[string]string)
	compSucceeded := make(map[string]bool)

	for _, t := range targets {
		grant, ok := grants[t.comp.EnvironmentName]
		if !ok {
			// Fallback to single grant if environment name was defaulted.
			for _, g := range grants {
				grant = g
				ok = true
				break
			}
		}
		compKey := t.comp.ProjectSlug + "/" + t.comp.Component
		if !ok {
			msg := fmt.Sprintf("no database access grant for environment %q", t.comp.EnvironmentName)
			failures = append(failures, fmt.Sprintf("%s/%s: %s", compKey, t.db.Database, msg))
			compFailed[compKey] = msg
			if p.Store != nil {
				_ = p.Store.RecordItemOutcome(ctx, t.comp.ProjectSlug, t.comp.Component, ItemKindDatabase, t.db.Database, false, p.now(), &msg)
			}
			continue
		}

		policy := DefaultCopies()
		if t.db.Copies != nil && !t.db.Copies.Empty() {
			policy = *t.db.Copies
		}
		now := p.now()
		retainUntil := RetainUntil(now, policy)

		res, err := p.Runner.DumpDatabase(ctx, DumpRequest{
			RunID:          rc.RunID,
			ProjectSlug:    t.comp.ProjectSlug,
			Component:      t.comp.Component,
			Database:       t.db.Database,
			Host:           grant.Host,
			Port:           grant.Port,
			RoleName:       grant.RoleName,
			Password:       grant.Password,
			ExcludedTables: t.db.ExcludedTables,
			Policy:         policy,
			RetainUntil:    retainUntil,
		})
		if err != nil {
			msg := err.Error()
			failures = append(failures, fmt.Sprintf("%s/%s: %s", compKey, t.db.Database, msg))
			compFailed[compKey] = msg
			if p.Store != nil {
				_ = p.Store.RecordItemOutcome(ctx, t.comp.ProjectSlug, t.comp.Component, ItemKindDatabase, t.db.Database, false, p.now(), &msg)
			}
			continue
		}

		dumped++
		compSucceeded[compKey] = true
		if p.Store != nil {
			created := res.CreatedAt
			if created.IsZero() {
				created = now
			}
			exclusive := res.DataAdded
			if exclusive <= 0 {
				exclusive = res.SizeBytes
			}
			_ = p.Store.RecordSnapshot(ctx, store.InsertBackupSnapshotParams{
				SnapshotID:     res.SnapshotID,
				RunID:          rc.RunID,
				ProjectSlug:    t.comp.ProjectSlug,
				Component:      t.comp.Component,
				Kind:           ItemKindDatabase,
				ItemName:       t.db.Database,
				CreatedAt:      created,
				CopiesDaily:    policy.Daily,
				CopiesWeekly:   policy.Weekly,
				CopiesMonthly:  policy.Monthly,
				CopiesYearly:   policy.Yearly,
				RetainUntil:    retainUntil,
				SizeBytes:      res.SizeBytes,
				ExclusiveBytes: exclusive,
			})
			_ = p.Store.RecordItemOutcome(ctx, t.comp.ProjectSlug, t.comp.Component, ItemKindDatabase, t.db.Database, true, created, nil)
		}
	}

	if p.Store != nil {
		now := p.now()
		seenComp := make(map[string]bool)
		for _, t := range targets {
			key := t.comp.ProjectSlug + "/" + t.comp.Component
			if seenComp[key] {
				continue
			}
			seenComp[key] = true
			if errMsg, failed := compFailed[key]; failed {
				e := errMsg
				_ = p.Store.RecordComponentOutcome(ctx, t.comp.ProjectSlug, t.comp.Component, false, now, &e)
			} else if compSucceeded[key] {
				_ = p.Store.RecordComponentOutcome(ctx, t.comp.ProjectSlug, t.comp.Component, true, now, nil)
			}
		}
	}

	payload := map[string]any{
		"dumped":   dumped,
		"total":    len(targets),
		"failures": failures,
	}
	if len(failures) > 0 {
		errMsg := fmt.Sprintf("dumped %d of %d databases; %d failed: %s", dumped, len(targets), len(failures), strings.Join(failures, "; "))
		return jsonStepResult(process.StatusFailed, errMsg, payload, &errMsg)
	}
	summary := fmt.Sprintf("dumped %d database(s) into restic", dumped)
	return jsonStepResult(process.StatusSucceeded, summary, payload, nil)
}

func (p *Process) stepFilesBackup(ctx context.Context, rc *process.RunContext) process.StepResult {
	plan, err := readPlanFromContext(rc)
	if err != nil {
		return process.Refused(err.Error())
	}

	type dirTarget struct {
		comp ComponentPlan
		dir  DirectoryPlan
	}
	var targets []dirTarget
	hasGithost := false
	for _, c := range plan.Components {
		if !c.BackedUp {
			continue
		}
		for _, d := range c.Directories {
			if d.BackedUp && strings.TrimSpace(d.HostPath) != "" {
				targets = append(targets, dirTarget{comp: c, dir: d})
				if IsGithostComponent(c) {
					hasGithost = true
				}
			}
		}
	}
	if len(targets) == 0 {
		return process.Skipped("no backed-up directories in plan")
	}

	if rc.DryRun {
		names := make([]string, 0, len(targets))
		for _, t := range targets {
			names = append(names, fmt.Sprintf("%s/%s:%s", t.comp.ProjectSlug, t.comp.Component, t.dir.Name))
		}
		repo := p.displayRepository(ctx)
		summary := fmt.Sprintf("dry run: would snapshot %d director(ies) into %s (%s)", len(targets), repo, strings.Join(names, ", "))
		return jsonStepResult(process.StatusSucceeded, summary, map[string]any{
			"dryRun":             true,
			"repository":         repo,
			"directories":        names,
			"githostRepackPause": hasGithost,
		}, nil)
	}

	if err := p.Runner.EnsureRepository(ctx); err != nil {
		return process.Refused(fmt.Sprintf("ensure restic repository: %v", err))
	}

	// Acquire qits-githost repack-pause lease before snapshotting any githost bare repos,
	// and always release it in defer using a fresh bounded context.
	var githostLeaseID string
	var githostLeaseErr error
	if hasGithost {
		ttl := int32(p.Config.CommandTimeout.Seconds())
		if ttl <= 0 || ttl > 3600 {
			ttl = 600
		}
		lease, _, err := AcquireRepackPause(ctx, rc.Peers, ttl, "backup")
		if err != nil {
			githostLeaseErr = err
		} else {
			githostLeaseID = lease.LeaseID
			defer func(id string) {
				relCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer cancel()
				_, _ = ReleaseRepackPause(relCtx, rc.Peers, id)
			}(githostLeaseID)
		}
	}

	snapshotted := 0
	var failures []string
	compFailed := make(map[string]string)
	compSucceeded := make(map[string]bool)

	for _, t := range targets {
		compKey := t.comp.ProjectSlug + "/" + t.comp.Component
		if IsGithostComponent(t.comp) && githostLeaseErr != nil {
			msg := githostLeaseErr.Error()
			failures = append(failures, fmt.Sprintf("%s/%s: %s", compKey, t.dir.Name, msg))
			compFailed[compKey] = msg
			if p.Store != nil {
				_ = p.Store.RecordItemOutcome(ctx, t.comp.ProjectSlug, t.comp.Component, ItemKindDirectory, t.dir.Name, false, p.now(), &msg)
			}
			continue
		}

		policy := DefaultCopies()
		if t.dir.Copies != nil && !t.dir.Copies.Empty() {
			policy = *t.dir.Copies
		}
		now := p.now()
		retainUntil := RetainUntil(now, policy)

		dirNode := strings.TrimSpace(t.dir.Node)
		if dirNode == "" {
			dirNode = strings.TrimSpace(t.comp.Node)
		}
		res, err := p.Runner.BackupDirectory(ctx, BackupDirectoryRequest{
			RunID:       rc.RunID,
			ProjectSlug: t.comp.ProjectSlug,
			Component:   t.comp.Component,
			DirName:     t.dir.Name,
			HostPath:    t.dir.HostPath,
			Node:        dirNode,
			Policy:      policy,
			RetainUntil: retainUntil,
		})
		if err != nil {
			msg := err.Error()
			failures = append(failures, fmt.Sprintf("%s/%s: %s", compKey, t.dir.Name, msg))
			compFailed[compKey] = msg
			if p.Store != nil {
				_ = p.Store.RecordItemOutcome(ctx, t.comp.ProjectSlug, t.comp.Component, ItemKindDirectory, t.dir.Name, false, p.now(), &msg)
			}
			continue
		}

		snapshotted++
		compSucceeded[compKey] = true
		if p.Store != nil {
			created := res.CreatedAt
			if created.IsZero() {
				created = now
			}
			exclusive := res.DataAdded
			if exclusive <= 0 {
				exclusive = res.SizeBytes
			}
			_ = p.Store.RecordSnapshot(ctx, store.InsertBackupSnapshotParams{
				SnapshotID:     res.SnapshotID,
				RunID:          rc.RunID,
				ProjectSlug:    t.comp.ProjectSlug,
				Component:      t.comp.Component,
				Kind:           ItemKindDirectory,
				ItemName:       t.dir.Name,
				CreatedAt:      created,
				CopiesDaily:    policy.Daily,
				CopiesWeekly:   policy.Weekly,
				CopiesMonthly:  policy.Monthly,
				CopiesYearly:   policy.Yearly,
				RetainUntil:    retainUntil,
				SizeBytes:      res.SizeBytes,
				ExclusiveBytes: exclusive,
			})
			_ = p.Store.UpdateItemDataSize(ctx, t.comp.ProjectSlug, t.comp.Component, ItemKindDirectory, t.dir.Name, res.SizeBytes, nil)
			_ = p.Store.RecordItemOutcome(ctx, t.comp.ProjectSlug, t.comp.Component, ItemKindDirectory, t.dir.Name, true, created, nil)
		}
	}

	if p.Store != nil {
		now := p.now()
		seenComp := make(map[string]bool)
		for _, t := range targets {
			key := t.comp.ProjectSlug + "/" + t.comp.Component
			if seenComp[key] {
				continue
			}
			seenComp[key] = true
			if errMsg, failed := compFailed[key]; failed {
				e := errMsg
				_ = p.Store.RecordComponentOutcome(ctx, t.comp.ProjectSlug, t.comp.Component, false, now, &e)
			} else if compSucceeded[key] {
				_ = p.Store.RecordComponentOutcome(ctx, t.comp.ProjectSlug, t.comp.Component, true, now, nil)
			}
		}
	}

	payload := map[string]any{
		"snapshotted":        snapshotted,
		"total":              len(targets),
		"failures":           failures,
		"githostRepackPause": githostLeaseID != "",
	}
	if len(failures) > 0 {
		errMsg := fmt.Sprintf("snapshotted %d of %d directories; %d failed: %s", snapshotted, len(targets), len(failures), strings.Join(failures, "; "))
		return jsonStepResult(process.StatusFailed, errMsg, payload, &errMsg)
	}
	summary := fmt.Sprintf("snapshotted %d director(ies) into restic", snapshotted)
	return jsonStepResult(process.StatusSucceeded, summary, payload, nil)
}

func (p *Process) stepCleanup(ctx context.Context, rc *process.RunContext) process.StepResult {
	plan, err := readPlanFromContext(rc)
	if err != nil {
		return process.Refused(err.Error())
	}

	// Build current policy index by (project, component, kind, itemName).
	type itemKey struct {
		project, component, kind, name string
	}
	type currentSpec struct {
		backedUp bool
		policy   CopiesPolicy
	}
	current := make(map[itemKey]currentSpec)
	for _, c := range plan.Components {
		for _, d := range c.Databases {
			pol := DefaultCopies()
			if d.Copies != nil && !d.Copies.Empty() {
				pol = *d.Copies
			}
			current[itemKey{c.ProjectSlug, c.Component, ItemKindDatabase, d.Database}] = currentSpec{
				backedUp: c.BackedUp && d.BackedUp,
				policy:   pol,
			}
		}
		for _, dir := range c.Directories {
			pol := DefaultCopies()
			if dir.Copies != nil && !dir.Copies.Empty() {
				pol = *dir.Copies
			}
			current[itemKey{c.ProjectSlug, c.Component, ItemKindDirectory, dir.Name}] = currentSpec{
				backedUp: c.BackedUp && dir.BackedUp,
				policy:   pol,
			}
		}
	}

	var snapshots []SnapshotRecord
	if rc.DryRun && p.Store != nil {
		rows, err := p.Store.ListActiveSnapshots(ctx)
		if err != nil {
			return process.Refused(fmt.Sprintf("list active snapshots: %v", err))
		}
		for _, row := range rows {
			snapshots = append(snapshots, SnapshotRecord{
				ID:          row.SnapshotID,
				ProjectSlug: row.ProjectSlug,
				Component:   row.Component,
				Kind:        row.Kind,
				ItemName:    row.ItemName,
				CreatedAt:   row.CreatedAt,
				Policy: CopiesPolicy{
					Daily:   row.CopiesDaily,
					Weekly:  row.CopiesWeekly,
					Monthly: row.CopiesMonthly,
					Yearly:  row.CopiesYearly,
				},
				RetainUntil: row.RetainUntil,
			})
		}
	} else {
		var listErr error
		snapshots, listErr = p.Runner.ListSnapshots(ctx)
		if listErr != nil {
			return process.Refused(fmt.Sprintf("list restic snapshots: %v", listErr))
		}
	}

	grouped := make(map[itemKey][]SnapshotRecord)
	for _, s := range snapshots {
		k := itemKey{s.ProjectSlug, s.Component, s.Kind, s.ItemName}
		grouped[k] = append(grouped[k], s)
	}

	now := p.now()
	var toForget []string
	keptTotal := 0
	for k, group := range grouped {
		spec := current[k] // zero value => backedUp: false (still protected by creation-time RetainUntil!)
		keep, forget := SelectForgettable(group, spec.backedUp, spec.policy, now)
		keptTotal += len(keep)
		toForget = append(toForget, forget...)
	}
	sort.Strings(toForget)

	if rc.DryRun {
		summary := fmt.Sprintf("dry run: would keep %d snapshot(s) and forget %d expired snapshot(s)", keptTotal, len(toForget))
		return jsonStepResult(process.StatusSucceeded, summary, map[string]any{
			"dryRun":      true,
			"kept":        keptTotal,
			"wouldForget": toForget,
		}, nil)
	}

	if len(toForget) > 0 {
		if err := p.Runner.ForgetAndPrune(ctx, toForget); err != nil {
			return process.Refused(fmt.Sprintf("forget and prune snapshots: %v", err))
		}
		if p.Store != nil {
			_ = p.Store.MarkSnapshotsDeleted(ctx, toForget, now)
		}
	}

	summary := fmt.Sprintf("kept %d snapshot(s), forgot %d expired snapshot(s)", keptTotal, len(toForget))
	return jsonStepResult(process.StatusSucceeded, summary, map[string]any{
		"kept":      keptTotal,
		"forgotten": toForget,
	}, nil)
}

func (p *Process) stepStats(ctx context.Context, rc *process.RunContext) process.StepResult {
	if rc.DryRun {
		return process.Skipped("dry run")
	}
	stats, err := p.Runner.RepoStats(ctx)
	if err != nil {
		return process.Refused(fmt.Sprintf("measure repo stats: %v", err))
	}
	repo := p.displayRepository(ctx)
	now := p.now()
	if p.Store != nil {
		if err := p.Store.UpsertRepoStats(ctx, repo, stats.TotalBytes, stats.SnapshotCount, now); err != nil {
			return process.Refused(fmt.Sprintf("persist repo stats: %v", err))
		}
		// Refresh per-item snapshot counts and exclusive backup bytes from active snapshots.
		active, err := p.Store.ListActiveSnapshots(ctx)
		if err == nil {
			type itemKey struct{ project, component, kind, name string }
			type agg struct {
				bytes int64
				count int32
			}
			byItem := make(map[itemKey]agg)
			for _, s := range active {
				k := itemKey{s.ProjectSlug, s.Component, s.Kind, s.ItemName}
				a := byItem[k]
				a.bytes += s.ExclusiveBytes
				a.count++
				byItem[k] = a
			}
			allItems, err := p.Store.ListAllItems(ctx)
			if err == nil {
				for _, item := range allItems {
					a := byItem[itemKey{item.ProjectSlug, item.Component, item.Kind, item.Name}]
					_ = p.Store.UpdateItemStats(ctx, item.ProjectSlug, item.Component, item.Kind, item.Name, a.bytes, a.count)
				}
				_ = p.Store.RecomputeTotals(ctx)
			}
		}
	}

	summary := fmt.Sprintf("repository %s: %d bytes across %d snapshot(s) (shared data counted once)", repo, stats.TotalBytes, stats.SnapshotCount)
	return jsonStepResult(process.StatusSucceeded, summary, map[string]any{
		"repository":    repo,
		"totalBytes":    stats.TotalBytes,
		"snapshotCount": stats.SnapshotCount,
	}, nil)
}

func (p *Process) stepDBRevoke(ctx context.Context, rc *process.RunContext) process.StepResult {
	grants := p.getGrants(rc.RunID)
	defer p.clearGrants(rc.RunID)

	if len(grants) == 0 {
		return process.Skipped("no database access grants to revoke")
	}

	envs := make([]string, 0, len(grants))
	for env := range grants {
		envs = append(envs, env)
	}
	sort.Strings(envs)

	var lastCall *peer.Call
	var lastAns *peer.Answer
	var failures []string
	revoked := 0

	for _, env := range envs {
		g := grants[env]
		ex := rc.Peers.Delete(ctx, peer.TargetDeployments, DeleteDatabaseAccessPath(g.GrantID, g.EnvironmentName))
		call := ex.Call
		ans := ex.Answer
		lastCall = &call
		lastAns = &ans
		if ans.Error != nil {
			failures = append(failures, fmt.Sprintf("%s: %s", g.GrantID, *ans.Error))
			continue
		}
		if !ans.OK() {
			status := 0
			if ans.HTTPStatus != nil {
				status = *ans.HTTPStatus
			}
			failures = append(failures, fmt.Sprintf("%s: HTTP %d", g.GrantID, status))
			continue
		}
		revoked++
	}

	if len(failures) > 0 {
		errMsg := fmt.Sprintf("revoked %d of %d grants; failures: %s", revoked, len(envs), strings.Join(failures, "; "))
		return process.StepResult{Status: process.StatusFailed, Call: lastCall, Answer: lastAns, Error: &errMsg}
	}
	summary := fmt.Sprintf("revoked %d ephemeral database grant(s)", revoked)
	return process.StepResult{Status: process.StatusSucceeded, Call: lastCall, Answer: lastAns, Summary: &summary}
}

func readPlanFromContext(rc *process.RunContext) (Plan, error) {
	raw, ok := rc.Answer(StepPlan)
	if !ok || len(raw) == 0 {
		return Plan{}, fmt.Errorf("missing %s answer in run context", StepPlan)
	}
	var plan Plan
	if err := json.Unmarshal(raw, &plan); err != nil {
		return Plan{}, fmt.Errorf("decode %s answer: %w", StepPlan, err)
	}
	return plan, nil
}

func jsonStepResult(status process.RunStatus, summary string, payload any, errMsg *string) process.StepResult {
	raw, _ := json.Marshal(payload)
	body := string(raw)
	s := summary
	res := process.StepResult{
		Status:  status,
		Answer:  &peer.Answer{Body: &body, RawJSON: raw},
		Summary: &s,
		Error:   errMsg,
	}
	return res
}
