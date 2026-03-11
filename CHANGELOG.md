# Changelog

## 0.0.3 (2026-03-11)

### Fixes

- Fix repository URL in package.json to match actual GitHub repo (provenance validation)
- Remove prepublishOnly hook that blocked npm publish in CI
- Add build step to CI publish job

## 0.0.2 (2026-03-11)

### Fixes

- Fix n8n linter errors (eslint config, icon path, sentence case in actions)
- Fix CI workflow branch name (main -> master)

## 0.0.1 (2026-03-11)

### Features

- **Discover Services**: Automatic gRPC service and method discovery via Server Reflection (v1 and v1alpha)
- **Invoke Method**: Call any gRPC method dynamically (unary, server-streaming, client-streaming, bidirectional)
- **Dynamic dropdowns**: Service and method selection populated at runtime from the server
- **Input schema inspection**: View field names, types, and nesting for any request message
- **JSON template generation**: Auto-generate request body templates from message schemas
- **Custom metadata**: Send arbitrary gRPC metadata headers with requests
- **Configurable timeout**: Per-call timeout support
- **AI Agent compatible**: Node can be used as a tool by n8n's AI Agent node
