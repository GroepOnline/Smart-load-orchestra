# Verification map

| Change | First check |
| --- | --- |
| [Binary packaging and usage](cli-binaries.md) | Run the smoke script |
| [Server planes](server-planes.md) | Run the server tests |
| [API contracts](openapi-contract.md) | Run make verify-openapi |
| [CI or runtime integration](architecture-gates.md) | Run make verify with Docker |

Use a clean checkout, the toolchain in go.mod and a fresh evidence directory. Keep the final verification log separate from diagnostic runs.
