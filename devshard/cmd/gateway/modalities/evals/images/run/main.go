// Command run asks a live gateway about the golden images. See ../README.md.
package main

import (
	"context"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"time"

	"devshard/cmd/gateway/modalities/evals/images"
)

const (
	apiKeyVariable     = "GATEWAY_API_KEY"
	defaultModel       = "moonshotai/Kimi-K2.6"
	defaultMaxTokens   = 2048
	defaultParallel    = 8
	defaultTimeout     = 3 * time.Minute
	defaultMinAccuracy = 0.8
	noGateway          = ""
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() error {
	gateway := flag.String("gateway", noGateway, "gateway base URL")
	model := flag.String("model", defaultModel, "model to ask")
	maxTokens := flag.Int("max-tokens", defaultMaxTokens, "output budget of one answer, reasoning included")
	parallel := flag.Int("parallel", defaultParallel, "questions in flight at once")
	timeout := flag.Duration("timeout", defaultTimeout, "longest wait for one answer")
	minAccuracy := flag.Float64("min-accuracy", defaultMinAccuracy, "share of right answers below which the run fails")
	flag.Parse()
	if *gateway == noGateway {
		return fmt.Errorf("name the gateway with -gateway")
	}
	examples, err := images.Load()
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	verdicts := images.Ask(ctx, images.Options{
		Gateway: *gateway, APIKey: os.Getenv(apiKeyVariable), Model: *model, MaxTokens: *maxTokens, Parallel: *parallel,
		Client: &http.Client{Timeout: *timeout},
	}, examples)
	accuracy, err := images.Report(os.Stdout, verdicts)
	if err != nil {
		return err
	}
	if accuracy < *minAccuracy {
		return fmt.Errorf("accuracy %.2f is below %.2f", accuracy, *minAccuracy)
	}
	return nil
}
