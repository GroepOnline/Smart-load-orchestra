package control

//go:generate go tool oapi-codegen -generate types,std-http-server,strict-server -package control -o server.gen.go ../../../api/openapi/control-v1.yaml
//go:generate python3 ../../../tools/generate-httpapi-tests.py
//go:generate python3 ../../../tools/generate-control-crud-adapters.py
