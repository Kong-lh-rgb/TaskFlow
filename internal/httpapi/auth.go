package httpapi

import (
	"errors"
	"log"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"

	"taskflow/internal/auth"
)

const userContextKey = "taskflow.user"

func currentUser(c *gin.Context) *auth.User {
	value, ok := c.Get(userContextKey)
	if !ok {
		return nil
	}
	user, ok := value.(auth.User)
	if !ok {
		return nil
	}
	return &user
}

// verifyOrigin blocks cookie-authenticated writes from unlisted browser
// origins. Requests without Origin (curl, health checks, tests) pass; the
// cookie itself is SameSite=Lax and HttpOnly.
func (h *Handler) verifyOrigin(c *gin.Context) {
	switch c.Request.Method {
	case http.MethodGet, http.MethodHead, http.MethodOptions:
		c.Next()
		return
	}

	origin := c.GetHeader("Origin")
	if origin == "" {
		c.Next()
		return
	}

	for _, allowed := range h.authCfg.AllowedOrigins {
		if origin == allowed {
			c.Next()
			return
		}
	}

	c.AbortWithStatusJSON(http.StatusForbidden, gin.H{
		"error": "origin is not allowed",
	})
}

// requireAuth resolves the session cookie and attaches the user.
// Missing/expired sessions are 401; a Redis outage is 503 (not a logout).
func (h *Handler) requireAuth(c *gin.Context) {
	if h.authCfg.Service == nil || h.authCfg.Limiter == nil {
		c.AbortWithStatusJSON(http.StatusServiceUnavailable, gin.H{
			"error": "authentication is not configured",
		})
		return
	}

	sessionID, err := c.Cookie(h.authCfg.CookieName)
	if err != nil || sessionID == "" {
		c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{
			"error": "authentication required",
		})
		return
	}

	user, err := h.authCfg.Service.Authenticate(
		c.Request.Context(), sessionID,
	)
	switch {
	case errors.Is(err, auth.ErrSessionNotFound):
		h.clearSessionCookie(c)
		c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{
			"error": "session expired",
		})
		return

	case errors.Is(err, auth.ErrUnavailable):
		h.metrics.RedisError()
		c.AbortWithStatusJSON(http.StatusServiceUnavailable, gin.H{
			"error": "authentication store is temporarily unavailable",
		})
		return

	case err != nil:
		log.Printf("Authenticate failed: %v", err)
		c.AbortWithStatusJSON(http.StatusInternalServerError, gin.H{
			"error": "authentication failed",
		})
		return
	}

	c.Set(userContextKey, user)
	c.Next()
}

type credentialsRequest struct {
	Email    string `json:"email"`
	Password string `json:"password"`
}

func (h *Handler) register(c *gin.Context) {
	if h.authCfg.Service == nil || h.authCfg.Limiter == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{
			"error": "authentication is not configured",
		})
		return
	}

	var req credentialsRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid JSON"})
		return
	}

	email := auth.NormalizeEmail(req.Email)
	if !h.allowAuthAttempt(c, "register", email) {
		return
	}

	user, sessionID, err := h.authCfg.Service.Register(
		c.Request.Context(), email, req.Password,
	)
	switch {
	case errors.Is(err, auth.ErrEmailTaken):
		c.JSON(http.StatusConflict, gin.H{
			"error": "email is already registered",
		})
		return
	case errors.Is(err, auth.ErrInvalidEmail):
		c.JSON(http.StatusBadRequest, gin.H{
			"error": "invalid email address",
		})
		return
	case errors.Is(err, auth.ErrWeakPassword):
		c.JSON(http.StatusBadRequest, gin.H{
			"error": "password must be between 8 and 128 characters",
		})
		return
	case errors.Is(err, auth.ErrUnavailable):
		h.metrics.RedisError()
		c.JSON(http.StatusServiceUnavailable, gin.H{
			"error": "session store is temporarily unavailable",
		})
		return
	case err != nil:
		log.Printf("Register failed: %v", err)
		c.JSON(http.StatusInternalServerError, gin.H{"error": "registration failed"})
		return
	}

	h.setSessionCookie(c, sessionID)
	c.Header("Cache-Control", "no-store")
	c.JSON(http.StatusCreated, user)
}

func (h *Handler) login(c *gin.Context) {
	if h.authCfg.Service == nil || h.authCfg.Limiter == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{
			"error": "authentication is not configured",
		})
		return
	}

	var req credentialsRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid JSON"})
		return
	}

	email := auth.NormalizeEmail(req.Email)
	if !h.allowAuthAttempt(c, "login", email) {
		return
	}

	user, sessionID, err := h.authCfg.Service.Login(
		c.Request.Context(), email, req.Password,
	)
	switch {
	case errors.Is(err, auth.ErrInvalidCredentials):
		// Deliberately identical for unknown email and wrong password.
		c.JSON(http.StatusUnauthorized, gin.H{
			"error": "invalid email or password",
		})
		return
	case errors.Is(err, auth.ErrUnavailable):
		h.metrics.RedisError()
		c.JSON(http.StatusServiceUnavailable, gin.H{
			"error": "session store is temporarily unavailable",
		})
		return
	case err != nil:
		log.Printf("Login failed: %v", err)
		c.JSON(http.StatusInternalServerError, gin.H{"error": "login failed"})
		return
	}

	h.setSessionCookie(c, sessionID)
	c.Header("Cache-Control", "no-store")
	c.JSON(http.StatusOK, user)
}

func (h *Handler) logout(c *gin.Context) {
	sessionID, _ := c.Cookie(h.authCfg.CookieName)

	if h.authCfg.Service != nil && sessionID != "" {
		if err := h.authCfg.Service.Logout(
			c.Request.Context(), sessionID,
		); err != nil {
			log.Printf("Logout session delete failed: %v", err)
		}
	}

	h.clearSessionCookie(c)
	c.Header("Cache-Control", "no-store")
	c.Status(http.StatusNoContent)
}

func (h *Handler) me(c *gin.Context) {
	user := currentUser(c)
	if user == nil {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "authentication required"})
		return
	}

	c.Header("Cache-Control", "no-store")
	c.JSON(http.StatusOK, user)
}

func (h *Handler) setSessionCookie(c *gin.Context, sessionID string) {
	c.SetSameSite(http.SameSiteLaxMode)
	c.SetCookie(
		h.authCfg.CookieName,
		sessionID,
		int(h.authCfg.SessionTTL/time.Second),
		"/",
		"",
		h.authCfg.CookieSecure,
		true,
	)
}

func (h *Handler) clearSessionCookie(c *gin.Context) {
	c.SetSameSite(http.SameSiteLaxMode)
	c.SetCookie(
		h.authCfg.CookieName,
		"",
		-1,
		"/",
		"",
		h.authCfg.CookieSecure,
		true,
	)
}

// allowAuthAttempt applies independent per-IP and per-email limits to
// registration/login. Redis failure fails closed: no session can be issued.
func (h *Handler) allowAuthAttempt(
	c *gin.Context,
	action string,
	email string,
) bool {
	ip := c.ClientIP()

	ipDecision, err := h.authCfg.Limiter.Allow(
		c.Request.Context(),
		"auth:"+action+":ip:"+ip,
		h.authCfg.AuthIPRateLimitPerMinute,
		time.Minute,
	)
	if err != nil {
		h.metrics.RedisError()
		c.JSON(http.StatusServiceUnavailable, gin.H{
			"error": "authentication store is temporarily unavailable",
		})
		return false
	}

	if !ipDecision.Allowed {
		h.writeRateLimited(c, "auth", ipDecision.RetryAfter)
		return false
	}

	if email == "" {
		return true
	}
	if len(email) > auth.MaxEmailLength {
		email = email[:auth.MaxEmailLength]
	}

	emailDecision, err := h.authCfg.Limiter.Allow(
		c.Request.Context(),
		"auth:"+action+":email:"+email,
		h.authCfg.AuthEmailRateLimitPerMinute,
		time.Minute,
	)
	if err != nil {
		h.metrics.RedisError()
		c.JSON(http.StatusServiceUnavailable, gin.H{
			"error": "authentication store is temporarily unavailable",
		})
		return false
	}

	if !emailDecision.Allowed {
		h.writeRateLimited(c, "auth", emailDecision.RetryAfter)
		return false
	}

	return true
}

// checkTaskRateLimit returns true when the request may create a task.
// Deep research fails closed when Redis is unavailable; ordinary tasks stay
// available because their cost is bounded by the executor, not the model.
func (h *Handler) checkTaskRateLimit(
	c *gin.Context,
	userID int64,
	name string,
) bool {
	deep := strings.TrimSpace(name) == "deep-research"

	scope := "task"
	limit := h.authCfg.TaskRateLimitPerMinute
	if deep {
		scope = "deep-research"
		limit = h.authCfg.DeepResearchRateLimitPerMinute
	}

	decision, err := h.authCfg.Limiter.Allow(
		c.Request.Context(),
		"task-create:"+strconv.FormatInt(userID, 10)+":"+scope,
		limit,
		time.Minute,
	)
	if err != nil {
		h.metrics.RedisError()
		if deep {
			c.JSON(http.StatusServiceUnavailable, gin.H{
				"error": "rate limiter unavailable; deep research creation is disabled",
			})
			return false
		}

		log.Printf("Rate limiter unavailable; allowing ordinary task: %v", err)
		return true
	}

	if !decision.Allowed {
		h.writeRateLimited(c, scope, decision.RetryAfter)
		return false
	}

	return true
}

func (h *Handler) writeRateLimited(
	c *gin.Context,
	scope string,
	retryAfter time.Duration,
) {
	seconds := int(math.Ceil(retryAfter.Seconds()))
	if seconds < 1 {
		seconds = 1
	}

	h.metrics.RateLimitRejected(scope)
	c.Header("Retry-After", strconv.Itoa(seconds))
	c.JSON(http.StatusTooManyRequests, gin.H{
		"error":       "rate limit exceeded",
		"retry_after": seconds,
	})
}
