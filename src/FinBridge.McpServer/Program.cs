using FinBridge.McpServer;
using ModelContextProtocol.Server;

// Create the HTTP application and register per-request security/audit services.
var builder = WebApplication.CreateBuilder(args);

builder.Services.AddHttpContextAccessor();
builder.Services.AddScoped<UserContext>();
builder.Services.AddScoped<AuditLogger>();

// Expose discovered MCP tools over the HTTP transport.
builder.Services.AddMcpServer()
    .WithHttpTransport()
    .WithToolsFromAssembly();

var app = builder.Build();

// Basic readiness endpoint for local development and container checks.
app.MapGet("/", () => Results.Ok(new
{
    Service = "FinBridge MCP Server (.NET 10)",
    McpEndpoint = "/mcp",
    Status = "Healthy"
}));

// MCP clients connect to this route using the configured HTTP transport.
app.MapMcp("/mcp");

app.Run();
