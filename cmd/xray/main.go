package main

import (
	"os"

	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"

	"github.com/go-logr/zerologr"
	_ "k8s.io/client-go/plugin/pkg/client/auth"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/triageagent-dev/x-ray/v2/internal/version"
	"github.com/triageagent-dev/x-ray/v2/internal/xray"
)

func init() {
	// Set controller-runtime logger before any k8s machinery starts — prevents
	// "log.SetLogger was never called" warning from the reflector goroutines.
	zerolog.TimeFieldFormat = zerolog.TimeFormatUnixMs
	log.Logger = zerolog.New(os.Stderr).With().Timestamp().Logger()
	logf.SetLogger(zerologr.New(&log.Logger))
}

func main() {
	limitMemoryFromCgroup()

	// Mode dispatch. `xray graph <sub>` runs the code graph (parse,
	// snapshot, serve retrieval — see graph.go); bare `xray` runs the server:
	// API, controller, voice and MCP. One binary, two modes.
	if len(os.Args) > 1 && os.Args[1] == "graph" {
		runGraph(os.Args[2:])
		return
	}

	o := parseOptions()
	xray.SetTrustedProxyHops(o.trustedProxyHops)
	setUpLogging(o.logLevel)
	if err := xray.ValidateContextCompression(o.voiceContextTriggerTokens, o.voiceContextTargetTokens); err != nil {
		log.Fatal().Err(err).Msg("invalid --voice-context-trigger-tokens / --voice-context-target-tokens")
	}
	log.Info().Str("version", version.Version).Str("addr", o.httpAddr).Bool("dev", o.dev).Msg("xray server starting")
	o.check()

	s := newMemoryServer(o, log.Logger)
	s.connectCluster()
	s.newWeb()
	s.run()
}
