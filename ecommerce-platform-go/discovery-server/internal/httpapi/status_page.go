package httpapi

import (
	"fmt"
	"html/template"
	"time"
)

type statusPageData struct {
	Hostname          string
	Port              string
	TotalApplications int
	TotalInstances    int
	EvictionInterval  string
	DefaultLease      string
	Uptime            string
	GeneratedAt       string
	Apps              []statusAppView
}

type statusAppView struct {
	Name      string
	Instances []statusInstanceView
}

type statusInstanceView struct {
	InstanceID   string
	Address      string
	Status       string
	BadgeClass   string
	HeartbeatAge string
	LeaseSecs    int
}

var statusPageTemplate = template.Must(template.New("status").Parse(`<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Discovery Server Status</title>
  <style>
    :root {
      color-scheme: light dark;
      --bg: #f6f8fa;
      --card: #ffffff;
      --border: #d0d7de;
      --text: #1f2328;
      --muted: #656d76;
      --accent: #0969da;
      --up-bg: #dafbe1;
      --up-fg: #116329;
      --other-bg: #ffebe9;
      --other-fg: #82071e;
    }
    @media (prefers-color-scheme: dark) {
      :root {
        --bg: #0d1117;
        --card: #161b22;
        --border: #30363d;
        --text: #e6edf3;
        --muted: #8b949e;
        --accent: #58a6ff;
        --up-bg: #12261e;
        --up-fg: #3fb950;
        --other-bg: #3c1618;
        --other-fg: #ff7b72;
      }
    }
    * { box-sizing: border-box; }
    body {
      margin: 0;
      padding: 24px;
      font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
      background: var(--bg);
      color: var(--text);
    }
    .container { max-width: 1080px; margin: 0 auto; }
    header {
      display: flex;
      flex-wrap: wrap;
      justify-content: space-between;
      align-items: baseline;
      gap: 12px;
      margin-bottom: 20px;
    }
    h1 { margin: 0; font-size: 1.5rem; }
    .meta { color: var(--muted); font-size: 0.9rem; }
    .summary {
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(180px, 1fr));
      gap: 12px;
      margin-bottom: 20px;
    }
    .card {
      background: var(--card);
      border: 1px solid var(--border);
      border-radius: 8px;
      padding: 16px;
    }
    .stat-label { color: var(--muted); font-size: 0.8rem; text-transform: uppercase; letter-spacing: 0.04em; }
    .stat-value { font-size: 1.6rem; font-weight: 600; margin-top: 4px; }
    table {
      width: 100%;
      border-collapse: collapse;
      background: var(--card);
      border: 1px solid var(--border);
      border-radius: 8px;
      overflow: hidden;
    }
    th, td {
      padding: 12px 14px;
      text-align: left;
      border-bottom: 1px solid var(--border);
      font-size: 0.92rem;
    }
    th {
      color: var(--muted);
      font-weight: 600;
      font-size: 0.8rem;
      text-transform: uppercase;
      letter-spacing: 0.03em;
    }
    tr:last-child td { border-bottom: none; }
    .badge {
      display: inline-block;
      padding: 2px 8px;
      border-radius: 999px;
      font-size: 0.78rem;
      font-weight: 600;
    }
    .badge-up { background: var(--up-bg); color: var(--up-fg); }
    .badge-other { background: var(--other-bg); color: var(--other-fg); }
    .mono { font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace; font-size: 0.86rem; }
    .empty { padding: 28px; text-align: center; color: var(--muted); }
    footer { margin-top: 16px; color: var(--muted); font-size: 0.82rem; }
  </style>
</head>
<body>
  <div class="container">
    <header>
      <h1>Discovery Server (Eureka-Compatible)</h1>
      <div class="meta">{{.Hostname}}:{{.Port}} &middot; Self-preservation OFF &middot; Eviction every {{.EvictionInterval}}</div>
    </header>

    <section class="summary">
      <div class="card">
        <div class="stat-label">Applications</div>
        <div class="stat-value">{{.TotalApplications}}</div>
      </div>
      <div class="card">
        <div class="stat-label">Total Instances</div>
        <div class="stat-value">{{.TotalInstances}}</div>
      </div>
      <div class="card">
        <div class="stat-label">Default Lease</div>
        <div class="stat-value">{{.DefaultLease}}</div>
      </div>
      <div class="card">
        <div class="stat-label">Uptime</div>
        <div class="stat-value">{{.Uptime}}</div>
      </div>
    </section>

    <section class="card" style="padding: 0;">
      {{if .Apps}}
      <table>
        <thead>
          <tr>
            <th>Application</th>
            <th>Instance ID</th>
            <th>IP:Port</th>
            <th>Status</th>
            <th>Last Heartbeat</th>
            <th>Lease (s)</th>
          </tr>
        </thead>
        <tbody>
          {{range .Apps}}
            {{$appName := .Name}}
            {{range .Instances}}
            <tr>
              <td><strong>{{$appName}}</strong></td>
              <td class="mono">{{.InstanceID}}</td>
              <td class="mono">{{.Address}}</td>
              <td><span class="badge {{.BadgeClass}}">{{.Status}}</span></td>
              <td>{{.HeartbeatAge}}</td>
              <td>{{.LeaseSecs}}</td>
            </tr>
            {{end}}
          {{end}}
        </tbody>
      </table>
      {{else}}
      <div class="empty">No instances currently registered.</div>
      {{end}}
    </section>

    <footer>Generated at {{.GeneratedAt}} UTC &middot; Endpoints: <code>/eureka/apps</code>, <code>/actuator/health</code>, <code>/actuator/prometheus</code></footer>
  </div>
</body>
</html>
`))

func formatDuration(d time.Duration) string {
	if d < 0 {
		d = 0
	}
	if d < time.Second {
		return fmt.Sprintf("%dms ago", d.Milliseconds())
	}
	if d < time.Minute {
		return fmt.Sprintf("%ds ago", int(d.Seconds()))
	}
	if d < time.Hour {
		return fmt.Sprintf("%dm%ds ago", int(d.Minutes()), int(d.Seconds())%60)
	}
	return fmt.Sprintf("%dh%dm ago", int(d.Hours()), int(d.Minutes())%60)
}

func formatUptime(d time.Duration) string {
	if d < 0 {
		d = 0
	}
	if d < time.Minute {
		return fmt.Sprintf("%ds", int(d.Seconds()))
	}
	if d < time.Hour {
		return fmt.Sprintf("%dm %ds", int(d.Minutes()), int(d.Seconds())%60)
	}
	return fmt.Sprintf("%dh %dm", int(d.Hours()), int(d.Minutes())%60)
}
