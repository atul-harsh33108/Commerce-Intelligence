package httpapi

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/ecommerce/discovery-server/internal/actuator"
	"github.com/ecommerce/discovery-server/internal/config"
	"github.com/ecommerce/discovery-server/internal/registry"
	"github.com/gin-gonic/gin"
	"go.opentelemetry.io/contrib/instrumentation/github.com/gin-gonic/gin/otelgin"
)

// Server wires the Gin HTTP routes for the Eureka API, HTML status page, and actuator endpoints.
type Server struct {
	cfg       config.Config
	reg       *registry.Registry
	metrics   *actuator.Metrics
	startedAt time.Time
}

// NewServer constructs a Server instance.
func NewServer(cfg config.Config, reg *registry.Registry, metrics *actuator.Metrics) *Server {
	return &Server{
		cfg:       cfg,
		reg:       reg,
		metrics:   metrics,
		startedAt: time.Now().UTC(),
	}
}

// Router builds the configured Gin engine.
func (s *Server) Router() *gin.Engine {
	engine := gin.New()
	engine.Use(gin.Recovery())
	engine.Use(otelgin.Middleware(config.ServiceName))
	if s.metrics != nil {
		engine.Use(s.metrics.Middleware())
	}

	engine.GET("/", s.handleStatusPage)

	engine.POST("/eureka/apps/:app", s.handleRegister)
	engine.PUT("/eureka/apps/:app/:instanceId", s.handleRenew)
	engine.DELETE("/eureka/apps/:app/:instanceId", s.handleDeregister)
	engine.GET("/eureka/apps", s.handleListApps)
	engine.GET("/eureka/apps/:app", s.handleGetApp)

	if s.metrics != nil {
		actuator.RegisterRoutes(engine, config.ServiceName, s.reg, s.metrics)
	}

	return engine
}

func (s *Server) handleRegister(c *gin.Context) {
	app := c.Param("app")
	body, err := c.GetRawData()
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "failed to read request body"})
		return
	}

	inst, err := decodeInstancePayload(body)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	s.reg.Register(app, inst)
	c.Status(http.StatusNoContent)
}

func decodeInstancePayload(body []byte) (registry.Instance, error) {
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return registry.Instance{}, fmt.Errorf("request body must be a JSON object")
	}

	// Accept both {"instance": {...}} wrapper and flat instance JSON.
	var wrapper struct {
		Instance json.RawMessage `json:"instance"`
	}
	if err := json.Unmarshal(trimmed, &wrapper); err != nil {
		return registry.Instance{}, fmt.Errorf("invalid JSON payload: %w", err)
	}

	target := trimmed
	inner := bytes.TrimSpace(wrapper.Instance)
	if len(inner) > 0 && !bytes.Equal(inner, []byte("null")) {
		if inner[0] != '{' {
			return registry.Instance{}, fmt.Errorf("instance field must be a JSON object")
		}
		target = inner
	}

	var inst registry.Instance
	if err := json.Unmarshal(target, &inst); err != nil {
		return registry.Instance{}, fmt.Errorf("invalid instance JSON: %w", err)
	}
	return inst, nil
}

func (s *Server) handleRenew(c *gin.Context) {
	app := c.Param("app")
	instanceID := c.Param("instanceId")
	if !s.reg.Renew(app, instanceID) {
		c.JSON(http.StatusNotFound, gin.H{
			"error": fmt.Sprintf("instance %s not found for app %s", instanceID, strings.ToUpper(app)),
		})
		return
	}
	c.Status(http.StatusOK)
}

func (s *Server) handleDeregister(c *gin.Context) {
	app := c.Param("app")
	instanceID := c.Param("instanceId")
	if !s.reg.Deregister(app, instanceID) {
		c.JSON(http.StatusNotFound, gin.H{
			"error": fmt.Sprintf("instance %s not found for app %s", instanceID, strings.ToUpper(app)),
		})
		return
	}
	c.Status(http.StatusOK)
}

func (s *Server) handleListApps(c *gin.Context) {
	c.JSON(http.StatusOK, s.reg.GetApps())
}

func (s *Server) handleGetApp(c *gin.Context) {
	app := c.Param("app")
	resp, ok := s.reg.GetApp(app)
	if !ok {
		c.JSON(http.StatusNotFound, gin.H{
			"error": fmt.Sprintf("no UP instances registered for app %s", strings.ToUpper(app)),
		})
		return
	}
	c.JSON(http.StatusOK, resp)
}

func (s *Server) handleStatusPage(c *gin.Context) {
	now := time.Now().UTC()
	snapshot := s.reg.SnapshotAll()
	appsCount, instCount := s.reg.Stats()

	apps := make([]statusAppView, 0, len(snapshot))
	for _, app := range snapshot {
		views := make([]statusInstanceView, 0, len(app.Instance))
		for _, inst := range app.Instance {
			addrHost := inst.IPAddr
			if addrHost == "" {
				addrHost = inst.HostName
			}
			badge := "badge-other"
			if inst.Status == registry.StatusUP {
				badge = "badge-up"
			}
			views = append(views, statusInstanceView{
				InstanceID:   inst.InstanceID,
				Address:      fmt.Sprintf("%s:%d", addrHost, inst.Port.Value),
				Status:       inst.Status,
				BadgeClass:   badge,
				HeartbeatAge: formatDuration(now.Sub(inst.LastHeartbeatAt)),
				LeaseSecs:    inst.LeaseInfo.DurationInSecs,
			})
		}
		apps = append(apps, statusAppView{
			Name:      app.Name,
			Instances: views,
		})
	}

	data := statusPageData{
		Hostname:          s.cfg.Hostname,
		Port:              s.cfg.ServerPort,
		TotalApplications: appsCount,
		TotalInstances:    instCount,
		EvictionInterval:  s.cfg.EvictionInterval.String(),
		DefaultLease:      s.cfg.DefaultLeaseDuration.String(),
		Uptime:            formatUptime(now.Sub(s.startedAt)),
		GeneratedAt:       now.Format("2006-01-02 15:04:05"),
		Apps:              apps,
	}

	var buf bytes.Buffer
	if err := statusPageTemplate.Execute(&buf, data); err != nil {
		c.String(http.StatusInternalServerError, "failed to render status page")
		return
	}
	c.Data(http.StatusOK, "text/html; charset=utf-8", buf.Bytes())
}
