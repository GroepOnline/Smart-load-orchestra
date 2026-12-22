package control

//go:generate go tool oapi-codegen -generate types,std-http-server,strict-server -package control -o server.gen.go ../../../api/openapi/control-v1.yaml
//go:generate go run ../../../tools/cmd/slo-tool generate-httpapi-tests
//go:generate go run ../../../tools/cmd/slo-tool generate-control-crud-adapters
