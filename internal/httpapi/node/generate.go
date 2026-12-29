package node

//go:generate go tool oapi-codegen -generate types,std-http-server,strict-server -package node -o server.gen.go ../../../api/openapi/node-v1.yaml
//go:generate go tool oapi-codegen -generate types,client -package node -o ../../../pkg/sdk/node/client.gen.go ../../../api/openapi/node-v1.yaml
//go:generate go run ../../../tools/cmd/slo-tool generate-httpapi-tests
