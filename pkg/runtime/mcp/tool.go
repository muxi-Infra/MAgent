package mcp

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	sdkmcp "github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
)

var defaultObjectSchema = json.RawMessage(`{"type":"object"}`)

type mcpTool struct {
	serverName string
	remoteName string
	decl       ai.Tool
	timeout    time.Duration
	sessions   *managedServer
}

func newMCPTool(serverName, exposedName string, remote *sdkmcp.Tool, timeout time.Duration, sessions *managedServer) (*mcpTool, error) {
	params := defaultObjectSchema
	if remote.InputSchema != nil {
		raw, err := json.Marshal(remote.InputSchema)
		if err != nil {
			return nil, fmt.Errorf("mcp: marshal inputSchema for %q: %w", exposedName, err)
		}
		if len(raw) > 0 && string(raw) != "null" {
			params = raw
		}
	}
	return &mcpTool{
		serverName: serverName,
		remoteName: remote.Name,
		decl: ai.Tool{
			Name:        exposedName,
			Description: remote.Description,
			Parameters:  params,
		},
		timeout:  timeout,
		sessions: sessions,
	}, nil
}

func (t *mcpTool) Declaration() ai.Tool {
	return ai.Tool{
		Name:        t.decl.Name,
		Description: t.decl.Description,
		Parameters:  append(json.RawMessage(nil), t.decl.Parameters...),
	}
}

func (t *mcpTool) Execute(ctx context.Context, call agent.ToolCall, _ func(agent.PartialResult)) (agent.ToolResult, error) {
	if err := ctx.Err(); err != nil {
		return agent.ToolResult{}, err
	}
	sess := t.sessions.activeSession()
	if sess == nil && t.sessions.hasStaticTools() {
		if err := t.sessions.ensureConnected(ctx); err != nil {
			return errorToolResult(fmt.Sprintf("mcp server %q connect failed: %v", t.serverName, err)), nil
		}
		sess = t.sessions.activeSession()
	}
	if sess == nil {
		return errorToolResult(fmt.Sprintf("mcp server %q is disconnected", t.serverName)), nil
	}

	var args any
	if len(call.Arguments) > 0 {
		args = call.Arguments
	}

	callCtx := withToolCallScope(ctx)
	var cancel context.CancelFunc
	if t.timeout > 0 {
		callCtx, cancel = context.WithTimeout(callCtx, t.timeout)
		defer cancel()
	}

	res, err := sess.CallTool(callCtx, &sdkmcp.CallToolParams{
		Name:      t.remoteName,
		Arguments: args,
	})
	if err != nil {
		if ctx.Err() != nil {
			return agent.ToolResult{}, ctx.Err()
		}
		return errorToolResult(fmt.Sprintf("mcp tool %q call failed: %v", t.decl.Name, err)), nil
	}

	contents := make([]ai.Content, 0, len(res.Content))
	for _, c := range res.Content {
		switch v := c.(type) {
		case *sdkmcp.TextContent:
			contents = append(contents, ai.TextContent{Text: v.Text})
		case *sdkmcp.ImageContent:
			contents = append(contents, ai.ImageContent{
				Data:     append([]byte(nil), v.Data...),
				MIMEType: v.MIMEType,
			})
		case *sdkmcp.EmbeddedResource:
			contents = append(contents, ai.TextContent{Text: formatEmbeddedResource(v.Resource)})
		default:
			if raw, merr := json.Marshal(c); merr == nil {
				contents = append(contents, ai.TextContent{Text: string(raw)})
			}
		}
	}
	if len(contents) == 0 && res.StructuredContent != nil {
		if raw, merr := json.Marshal(res.StructuredContent); merr == nil {
			contents = append(contents, ai.TextContent{Text: string(raw)})
		}
	}

	return agent.ToolResult{
		Content:           contents,
		StructuredContent: res.StructuredContent,
		IsError:           res.IsError,
	}, nil
}

func errorToolResult(msg string) agent.ToolResult {
	return agent.ToolResult{
		Content: []ai.Content{ai.TextContent{Text: msg}},
		IsError: true,
	}
}

func formatEmbeddedResource(res *sdkmcp.ResourceContents) string {
	if res == nil {
		return ""
	}
	if res.Text != "" {
		if res.URI != "" {
			return fmt.Sprintf("[resource %s]\n%s", res.URI, res.Text)
		}
		return res.Text
	}
	if len(res.Blob) > 0 {
		return fmt.Sprintf("[resource %s (%s, %d bytes)]", res.URI, res.MIMEType, len(res.Blob))
	}
	return fmt.Sprintf("[resource %s]", res.URI)
}
