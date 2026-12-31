// Command qits-orchestrator-goservice is qits-orchestrator in Go (qits-4212):
// technical process orchestration (gc, scan, sbom-check), PostgreSQL audit log
// (op_run, op_step), daily schedules, debounced deployment-triggered GC, and
// artifacts cleanup repository listing.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"qits.wohlben.eu/qits-eventstream-golib"
	"qits.wohlben.eu/qits-integrations-golib/auth"
	"qits.wohlben.eu/qits-integrations-golib/db"
	"qits.wohlben.eu/qits-integrations-golib/health"
	"qits.wohlben.eu/qits-integrations-golib/httpx"
	"qits.wohlben.eu/qits-integrations-golib/telemetry"
	"qits.wohlben.eu/qits-integrations-golib/tlscert"
	"qits.wohlben.eu/qits-integrations-golib/tlsserve"
	"qits.wohlben.eu/qits-integrations-golib/trust"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/backupmetrics"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/bus"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/config"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/ingress"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/peer"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/backup"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/gc"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/restoretest"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/sbomcheck"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/scan"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/run"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/schedule"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/server"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/store"
	"qits.wohlben.eu/qits-orchestrator-goservice/migrations"
)

const Publisher = "qits-orchestrator-goservice"

// stopRunsWithin is how long after the stop signal a run in progress may still finish; then it is
// cut short and recorded as interrupted. See run.recordWithin for the stop grace this fits into.
const stopRunsWithin = 15 * time.Second

func main() { os.Exit(start(nil)) }

// start runs the service until SIGINT or SIGTERM and returns its exit code.
// listening, when set, is told the bound addresses.
func start(listening func(plain, secure net.Addr)) int {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	stopHangups := ignoreHangups(slog.Default())
	err := runService(ctx, listening)
	stopHangups()
	stop()
	if err != nil {
		fmt.Fprintf(os.Stderr, "qits-orchestrator-goservice stopped: %v\n", err)
		slog.Error("qits-orchestrator-goservice stopped", "error", err)
		return 1
	}
	return 0
}

func ignoreHangups(log *slog.Logger) func() {
	hup := make(chan os.Signal, 1)
	signal.Notify(hup, syscall.SIGHUP)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for range hup {
			log.Warn("ignored a SIGHUP: only SIGINT and SIGTERM stop this service")
		}
	}()
	return func() {
		signal.Stop(hup)
		close(hup)
		<-done
	}
}

func runService(ctx context.Context, listening func(plain, secure net.Addr)) error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	tokens, err := auth.FromEnv()
	if err != nil {
		return err
	}
	certificate, err := certificateFromEnv(cfg, tokens)
	if err != nil {
		return err
	}
	shutdownTel, err := telemetry.Setup(ctx, telemetry.Options{Tokens: tokens})
	switch {
	case errors.Is(err, telemetry.ErrNoEndpoint):
		shutdownTel = func(context.Context) error { return nil }
	case err != nil:
		return err
	}
	defer func() { _ = shutdownTel(context.Background()) }()

	log := telemetry.Logger(cfg.AppName)
	slog.SetDefault(log)

	// --- Primary database (qits_orchestrator) ---
	pool, err := db.OpenFromEnv(ctx)
	if err != nil {
		return fmt.Errorf("open primary db: %w", err)
	}
	defer pool.Close()
	pool.Patience = cfg.DBRetryDeadline
	if _, err := migrations.Apply(ctx, pool); err != nil {
		return fmt.Errorf("apply primary migrations: %w", err)
	}

	// --- Eventstream database (qits_orchestrator_eventstream) ---
	esCfg, err := db.ConfigFromPrefix("QITS_RESOURCE_EVENTSTREAM")
	if err != nil {
		return fmt.Errorf("load eventstream db config: %w", err)
	}
	esdb, err := db.Open(ctx, esCfg)
	if err != nil {
		return fmt.Errorf("open eventstream db: %w", err)
	}
	defer esdb.Close()
	esdb.Patience = cfg.DBRetryDeadline
	if err := migrations.AdoptV1(ctx, esdb, eventstream.Migrations, "public.outbox_event"); err != nil {
		return fmt.Errorf("adopt eventstream schema: %w", err)
	}
	if _, err := db.Migrate(ctx, esdb, eventstream.Migrations, db.MigrateOptions{}); err != nil {
		return fmt.Errorf("apply eventstream migrations: %w", err)
	}

	// --- Process engine, peer client, and store ---
	runStore := store.NewRunStore(pool, cfg.RunsAbandonAfter, log)
	backupStore := store.NewBackupStore(pool)
	peerClient := peer.NewHTTPClient(cfg.Targets, cfg.CallTimeout, tokens, log)
	backupRunner := backup.NewExecRunner(cfg.Backup, cfg.RestoreTest)
	backupRunner.Peers = peerClient
	backupRunner.WorkloadCert = backup.NewWorkloadCertCache(trust.WorkloadURL(), httpx.NewClient(nil), tokens)
	if tokens != nil && tokens.ClientID != "" && tokens.ClientSecret != "" {
		backupRunner.RegistryLogin = &backup.NodesRegistryLogin{
			Username: tokens.ClientID,
			Password: tokens.ClientSecret,
		}
	}

	shortfall := &backupmetrics.ShortfallState{}
	gcProc := gc.New(cfg.Gc)
	scanProc := scan.New(cfg.Scan)
	sbomProc := sbomcheck.New(cfg.SbomCheck)
	backupProc := backup.New(cfg.Backup, backupStore, backupRunner)
	restoreTestProc := restoretest.New(cfg.RestoreTest, backupStore, backupRunner)
	restoreTestProc.Shortfall = shortfall
	restoreTestProc.Log = log
	registry := process.NewRegistry(gcProc, scanProc, sbomProc, backupProc, restoreTestProc)

	if reg, err := backupmetrics.Register(runStore, cfg.Backup, cfg.RestoreTest, shortfall, time.Now().UTC()); err != nil {
		log.Warn("could not register backup observability gauges", "error", err)
	} else {
		defer func() { _ = reg.Unregister() }()
	}

	announcer := bus.NewAnnouncer(log)
	executor := run.NewExecutor(registry, runStore, peerClient, announcer, log)
	defer executor.Shutdown(stopRunsWithin)
	// From the signal on, not after the HTTP drain: the drain alone may last the whole stop grace.
	context.AfterFunc(ctx, func() { executor.Shutdown(stopRunsWithin) })
	reads := run.NewReads(registry, runStore)
	cleanup := gc.NewArtifactsCleanup(cfg.Gc, peerClient)

	deployTrigger := schedule.NewGcDeployTrigger(cfg.Gc, executor, nil, log)
	defer deployTrigger.Stop()

	// --- Eventstream ---
	if cfg.EventstreamEnabled {
		listeners := bus.Listeners(bus.Deps{
			DeployTrigger: deployTrigger,
			Certificate:   certificate,
			Log:           log,
		})
		esBus, err := eventstream.New(eventstream.Options{
			Tokens:        tokens,
			Client:        httpx.NewClient(nil),
			DB:            esdb,
			Causation:     func(ctx context.Context) string { return httpx.From(ctx).CausationID },
			WithCausation: httpx.WithCausation,
			OnBehalfOf:    func(ctx context.Context) string { return httpx.From(ctx).OnBehalfOf },
			Logger:        telemetry.Logger("eventstream"),
			Publisher:     Publisher,
			Listeners:     listeners,
		})
		if err != nil {
			return fmt.Errorf("init eventstream: %w", err)
		}
		announcer.SetBus(esBus)
		go esBus.Run(ctx)
	}

	// --- Schedules ---
	if err := schedule.StartAll(ctx, cfg, executor, log); err != nil {
		return fmt.Errorf("start schedules: %w", err)
	}
	restoreTestSched := &schedule.RestoreTestScheduler{
		Config:       cfg.RestoreTest,
		Runs:         runStore,
		Backups:      backupStore,
		Peers:        peerClient,
		Starter:      executor,
		NominateNode: restoreTestProc.NominateNode,
		Shortfall:    shortfall,
		Log:          log,
	}
	go restoreTestSched.Run(ctx)

	go schedule.RunInterrupted(ctx, cfg, runStore, executor, deployTrigger, log)
	go schedule.RunPurge(ctx, cfg.Keep, runStore, log)

	// --- Health & HTTP server ---
	var probes health.Registry
	probes.AddReadiness("database", pool.Ping)
	probes.AddReadiness("eventstream database", esdb.Ping)
	if certificate != nil {
		probes.AddReadiness("public-certificate", func(context.Context) error {
			if !certificate.Ready() {
				return errors.New("no public certificate yet")
			}
			return nil
		})
	}

	validator := auth.NewValidator()
	appHandler := server.New(server.Deps{
		Auth:             validator,
		Registry:         registry,
		Reads:            reads,
		Executor:         executor,
		RunStore:         runStore,
		Cleanup:          cleanup,
		BackupStore:      backupStore,
		BackupRunner:     backupRunner,
		BackupRepository: cfg.Backup.Repository,
		Peers:            peerClient,
		Probes:           &probes,
		Log:              log,
	})
	handler := ingress.Wrap(appHandler, ingressOptions(cfg, certificate, validator, tokens, log))

	plain, err := net.Listen("tcp", cfg.Addr)
	if err != nil {
		return err
	}
	opts := tlsserve.Options{
		PlainListener: plain,
		Log:           log,
		Linger:        30 * time.Second,
		ShutdownDelay: -1,
	}
	var secure net.Addr
	if certificate != nil {
		go certificate.Run(ctx)
		tl, err := net.Listen("tcp", cfg.TLSAddr)
		if err != nil {
			plain.Close()
			return err
		}
		opts.Source, opts.TLSListener, opts.ShutdownDelay, secure = certificate, tl, 0, tl.Addr()
	}
	log.Info("qits-orchestrator-goservice listening",
		"addr", plain.Addr().String(),
		"tls", secure != nil,
		"gate", certificate != nil && cfg.Ingress.Gate)
	if listening != nil {
		listening(plain.Addr(), secure)
	}
	return tlsserve.Serve(ctx, handler, opts)
}

func certificateFromEnv(cfg config.Config, tokens tlscert.TokenSource) (*tlscert.Holder, error) {
	if !cfg.Ingress.TLS {
		return nil, nil
	}
	if strings.TrimSpace(os.Getenv(tlscert.EnvCertFile)) == "" && strings.TrimSpace(os.Getenv(tlscert.EnvKeyFile)) == "" {
		return nil, nil
	}
	return tlscert.New(tlscert.Options{Tokens: tokens})
}

func ingressOptions(
	cfg config.Config,
	certificate *tlscert.Holder,
	validator *auth.Validator,
	tokens *auth.ClientCredentials,
	log *slog.Logger,
) ingress.Options {
	if certificate == nil {
		return ingress.Options{}
	}
	o := ingress.Options{CORS: cfg.Ingress.CORS, Domain: cfg.Domain}
	if cfg.Ingress.Gate {
		o.Gate = &auth.Normalizer{Validator: validator, Client: tokens, Log: log}
		o.Session = &auth.SessionGate{
			Client: tokens,
			Paths:  ingress.SessionPaths,
			Log:    log,
		}
	}
	return o
}
