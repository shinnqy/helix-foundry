package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os/signal"
	"syscall"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	gomysql "github.com/go-sql-driver/mysql"
	"github.com/grpc-ecosystem/grpc-gateway/v2/runtime"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.uber.org/dig"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"

	"github.com/helixdb/helix-foundry/backend/api"
	foundryconfig "github.com/helixdb/helix-foundry/backend/config"
	"github.com/helixdb/helix-foundry/backend/local"
	"github.com/helixdb/helix-foundry/backend/local/directory"
	directoryv1 "github.com/helixdb/helix-foundry/backend/pb/gen/go/helix/foundry/directory/v1"
	foundryv1 "github.com/helixdb/helix-foundry/backend/pb/gen/go/helix/foundry/v1"
	"github.com/helixdb/helix-foundry/backend/pkg/helixgateway"
	"github.com/helixdb/helix-foundry/backend/pkg/log"
	"github.com/helixdb/helix-foundry/backend/server/endpoint"
	"github.com/helixdb/helix-foundry/backend/store"
	foundrysyncworker "github.com/helixdb/helix-foundry/backend/workers/foundry-sync-worker"
)

// shutdownGrace is how long the install's parts get to stop.
const shutdownGrace = 30 * time.Second

// component is one part of the install that runs until stopped: the front
// end, foundry-read and each worker.
type component interface {
	Name() string
	Start(ctx context.Context) error
	Stop(ctx context.Context) error
}

func run(parent context.Context, cfg *Config) error {
	ctx, stop := signal.NotifyContext(parent, syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	logger := log.New(cfg.Log.Format, cfg.Log.Level)
	// Code that logs with no logger of its own, such as each call's
	// grpc.unary line, logs in the same format and level.
	slog.SetDefault(logger)
	ctx = log.Into(ctx, logger)
	fcfg := cfg.foundry()

	db, err := openDB(ctx, cfg.DB.DSN)
	if err != nil {
		return err
	}
	defer func() { _ = db.Close() }()
	logger.Info("running db migrations")
	if err := local.Migrate(ctx, db); err != nil {
		return err
	}
	dir := directory.NewStore(db)
	if err := dir.SeedOwner(ctx); err != nil {
		return err
	}
	directorySvc := directory.NewService(dir, cfg.Local.HelixURL, helixgateway.NewHTTPClient(directory.QueryTimeout))
	switch seeded, err := directorySvc.SeedWorkspace(ctx); {
	case err != nil:
		return err
	case seeded != nil:
		logger.Info("created the owner's first workspace", "workspace", seeded.GetId(), "name", seeded.GetDisplayName())
	}
	awsCfg := local.AWSConfig(cfg.AWS.Region, cfg.Local.S3)
	if err := local.CreateBucket(ctx, s3.NewFromConfig(awsCfg), fcfg.Foundry.Sync.DataBucket); err != nil {
		return err
	}
	st := store.NewMySQL(db, local.Workspaces{})
	probes := newProbes(db.PingContext, logger)
	f, err := newFront(ctx, cfg, logger, probes, directorySvc, dir, st)
	if err != nil {
		return err
	}
	parts, err := buildWorkers(fcfg, logger, probes, st, awsCfg)
	if err != nil {
		_ = f.Stop(ctx)
		return err
	}
	healthLn, err := net.Listen("tcp", cfg.Local.Listen.Health)
	if err != nil {
		_ = f.Stop(ctx)
		return fmt.Errorf("health listen %s: %w", cfg.Local.Listen.Health, err)
	}
	return serve(ctx, logger, probes, healthLn, append([]component{f}, parts...))
}

func openDB(ctx context.Context, dsn string) (*sql.DB, error) {
	mc, err := gomysql.ParseDSN(dsn)
	if err != nil {
		return nil, fmt.Errorf("parse db.dsn: %w", err)
	}
	// Times scan as time.Time; parameters are interpolated, so statements
	// run on the text protocol; and an UPDATE reports the rows it matched,
	// so a guarded write that changes nothing is not taken for a missing
	// row.
	mc.ParseTime, mc.InterpolateParams, mc.ClientFoundRows = true, true, true
	connector, err := gomysql.NewConnector(mc)
	if err != nil {
		return nil, fmt.Errorf("configure mysql: %w", err)
	}
	db := sql.OpenDB(connector)
	db.SetMaxOpenConns(25)
	db.SetMaxIdleConns(5)
	db.SetConnMaxLifetime(30 * time.Minute)
	// The database may still be starting: wait for it a while.
	for attempt := 1; ; attempt++ {
		pingCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		err = db.PingContext(pingCtx)
		cancel()
		if err == nil || attempt == 30 || ctx.Err() != nil {
			break
		}
		time.Sleep(time.Second)
	}
	if err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("ping mysql: %w", err)
	}
	return db, nil
}

type front struct {
	ep *endpoint.Endpoint
}

func newFront(ctx context.Context, cfg *Config, logger *slog.Logger, probes *probes, directorySvc *directory.Service, dir *directory.Store,
	st store.Store) (*front, error) {
	auth, err := local.NewAuthenticator(cfg.Local.SiteToken, dir, logger.With("component", "auth"))
	if err != nil {
		return nil, err
	}
	fcfg := cfg.foundry()
	ep, err := endpoint.New(endpoint.Options{
		Name: "foundry", Logger: logger.With("service", "foundry"), Health: probes,
		GRPC: endpoint.GRPC{Listen: cfg.Local.Listen.GRPC, MaxRecvMsgMB: 16}, HTTP: endpoint.HTTP{Listen: cfg.Local.Listen.REST},
		Interceptor: auth, BuildGateway: true,
		// local/compose.yaml publishes REST on this machine's loopback for
		// agents and the Assistant's helper; the probes stay on the health
		// listener (serve), which isn't published.
		NoProbes: true,
	})
	if err != nil {
		return nil, err
	}
	foundrySvc, err := api.New(api.Deps{Cfg: fcfg, DB: st})
	if err != nil {
		_ = ep.GracefulStop(ctx)
		return nil, err
	}
	f := &front{ep: ep}
	directoryv1.RegisterDirectoryServiceServer(ep.GRPC, directorySvc)
	foundrySvc.Register(ep.GRPC)
	for _, register := range []func(context.Context, *runtime.ServeMux, *grpc.ClientConn) error{
		directoryv1.RegisterDirectoryServiceHandler, foundryv1.RegisterFoundryServiceHandler,
	} {
		if err := register(ctx, ep.Gateway, ep.GatewayConn); err != nil {
			_ = f.Stop(ctx)
			return nil, err
		}
	}
	return f, nil
}

func (f *front) Name() string { return "foundry" }

func (f *front) Start(ctx context.Context) error {
	return f.ep.Serve(ctx)
}

func (f *front) Stop(ctx context.Context) error {
	return f.ep.GracefulStop(ctx)
}

// serve runs parts and the health listener until ctx ends or one of them
// exits, then stops them, the front end (parts[0]) last.
var workers = []any{foundrysyncworker.New}

func buildWorkers(cfg *foundryconfig.Config, logger *slog.Logger, probes *probes, st store.Store, awsCfg aws.Config) ([]component, error) {
	c := dig.New()
	for _, provide := range []any{
		func() *foundryconfig.Config { return cfg },
		func() *slog.Logger { return logger },
		func() endpoint.Health { return probes },
		func() store.Store { return st },
		func() aws.Config { return awsCfg },
	} {
		if err := c.Provide(provide); err != nil {
			return nil, err
		}
	}
	for _, constructor := range workers {
		if err := c.Provide(constructor, dig.Group("components"), dig.As(new(component))); err != nil {
			return nil, err
		}
	}
	var parts []component
	err := c.Invoke(func(in struct {
		dig.In
		Parts []component `group:"components"`
	}) {
		parts = in.Parts
	})
	if err != nil {
		return nil, fmt.Errorf("build workers: %w", err)
	}
	return parts, nil
}

func serve(ctx context.Context, logger *slog.Logger, probes *probes, healthLn net.Listener, parts []component) error {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", probes.LivenessHandler())
	mux.HandleFunc("/readyz", probes.ReadinessHandler())
	mux.Handle("/metrics", promhttp.Handler())
	healthSrv := &http.Server{Handler: mux, ReadHeaderTimeout: 10 * time.Second}

	eg, egCtx := errgroup.WithContext(ctx)
	eg.Go(func() error {
		if err := healthSrv.Serve(healthLn); !errors.Is(err, http.ErrServerClosed) {
			return fmt.Errorf("health: %w", err)
		}
		return nil
	})
	for _, p := range parts {
		eg.Go(func() error {
			logger.Info("started", "part", p.Name())
			if err := p.Start(egCtx); err != nil && !errors.Is(err, context.Canceled) {
				return fmt.Errorf("%s: %w", p.Name(), err)
			}
			return nil
		})
	}
	probes.markReady()
	logger.Info("foundry ready")

	<-egCtx.Done()
	logger.Info("foundry shutdown", "reason", egCtx.Err())
	shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownGrace)
	defer cancel()
	for i := len(parts) - 1; i >= 0; i-- {
		if err := parts[i].Stop(shutdownCtx); err != nil {
			logger.Error("stop", "part", parts[i].Name(), "err", err)
		}
	}
	_ = healthSrv.Shutdown(shutdownCtx)
	if err := eg.Wait(); err != nil && !errors.Is(err, context.Canceled) {
		return err
	}
	return nil
}
