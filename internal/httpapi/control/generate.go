package control

//go:generate go tool oapi-codegen -generate types,std-http-server,strict-server -package control -o server.gen.go ../../../api/openapi/control-v1.yaml
//go:generate go run ../../../tools/gen-httpapi-tests
//go:generate go run ../../../tools/gen-control-crud-adapters
