package main

import (
	"log/slog"

	"github.com/krateo-platformops/snowplow/internal/authn"
	restactionsapi "github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
)

// setTargetTokens installs the targets whose stages present a token made out to them
// (TARGET_TOKENS, rendered by the chart). A setting that cannot be read is an error, and
// snowplow does not start.
func setTargetTokens(log *slog.Logger, setting, selfURL, selfAudience string, client *authn.Client) error {
	audiences, err := restactionsapi.ParseTargetTokens(setting, selfURL, selfAudience)
	if err != nil {
		return err
	}
	restactionsapi.SetTargetTokens(audiences, authn.NewTargetTokens(client).Token)
	if len(audiences) > 0 {
		log.Info("stages present a token made out to their target", slog.Int("targets", len(audiences)))
	}
	return nil
}
