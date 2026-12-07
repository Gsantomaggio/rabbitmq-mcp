# ADR 0001: Use MCP Python SDK 2.x `MCPServer`
Status: accepted. PyPI's current `mcp` is 2.3.0, where `FastMCP` was renamed `MCPServer`
(`mcp.server.mcpserver`) and `mcp.server.fastmcp` raises on import. We target 2.x, pinned `<3`.
Remote auth uses `token_verifier` + `AuthSettings`; tests use the in-memory `mcp.client.Client`.
Consequence: examples written for 1.x FastMCP do not apply.
