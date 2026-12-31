package control

//go:generate go tool oapi-codegen -generate types,std-http-server,strict-server -package control -o server.gen.go ../../../api/openapi/control-v1.yaml
//go:generate go run ../../../tools/cmd/gen-orchestra-go-sdk -spec ../../../api/openapi/control-v1.yaml -package control -out ../../../pkg/sdk/control
//go:generate go run ../../../tools/cmd/slo-tool generate-httpapi-tests
//go:generate go run ../../../tools/cmd/slo-tool generate-control-crud-adapters
//go:generate go run ../../../tools/cmd/slo-tool generate-mcp-tools
