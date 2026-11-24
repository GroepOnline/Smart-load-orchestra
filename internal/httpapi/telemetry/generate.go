package telemetry

//go:generate go tool oapi-codegen -generate types,std-http-server,strict-server -package telemetry -o server.gen.go ../../../api/openapi/telemetry-v1.yaml
//go:generate python3 ../../../tools/generate-httpapi-tests.py
