package plugin

import (
	"github.com/cloudquery/cloudquery/plugins/source/postgresql/v1/client"
	"github.com/cloudquery/plugin-sdk/v4/plugin"
)

var (
	Name    = "postgresql"
	Kind    = "source"
	Team    = "cloudquery"
	Version = "v1.0.0"
)

func Plugin() *plugin.Plugin {
	return plugin.NewPlugin(
		Name,
		Version,
		Configure,
		plugin.WithKind(Kind),
		plugin.WithTeam(Team),
		plugin.WithJSONSchema(client.JSONSchema),
		plugin.WithConnectionTester(TestConnection),
	)
}
