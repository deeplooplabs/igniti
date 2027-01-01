module github.com/deeplooplabs/orbit/_examples/start

go 1.25

require (
	github.com/deeplooplabs/orbit v0.5.0
	github.com/deeplooplabs/orbit/contrib/builtin v0.5.0
	github.com/deeplooplabs/orbit/contrib/config v0.5.0
	github.com/deeplooplabs/orbit/contrib/sql v0.5.0
	github.com/deeplooplabs/orbit/contrib/sql/starter v0.5.0
	github.com/deeplooplabs/orbit/contrib/start v0.5.0
	github.com/deeplooplabs/orbit/contrib/web v0.5.0
	github.com/deeplooplabs/orbit/contrib/web/starter v0.5.0
	github.com/google/wire v0.7.0
)

require (
	github.com/google/subcommands v1.2.0 // indirect
	github.com/pmezard/go-difflib v1.0.0 // indirect
	golang.org/x/mod v0.20.0 // indirect
	golang.org/x/sync v0.8.0 // indirect
	golang.org/x/tools v0.24.1 // indirect
	gopkg.in/yaml.v3 v3.0.1 // indirect
)

tool github.com/google/wire/cmd/wire
