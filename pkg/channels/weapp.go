package channels

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/sipeed/picoclaw/pkg/bus"
	"github.com/sipeed/picoclaw/pkg/config"
	"github.com/sipeed/picoclaw/pkg/logger"
)

// WeAppChannel 微信小程序Channel
type WeAppChannel struct {
	*BaseChannel
	config      *config.Config
	weappConfig config.WeAppConfig
	server      *http.Server

	// 用户会话管理
	sessions   map[string]*WeAppSession // openid -> session
	sessionsMu sync.RWMutex

	// 等待响应的消息
	pendingMsgs map[string]chan *WeAppResponse // request_id -> response chan
	pendingMu   sync.RWMutex
}

// WeAppSession 微信小程序用户会话
type WeAppSession struct {
	OpenID     string
	UnionID    string
	SessionKey string
	Token      string
	ExpireAt   time.Time
}

// WeAppRequest 小程序请求结构
type WeAppRequest struct {
	Action    string                 `json:"action"`
	Token     string                 `json:"token,omitempty"`
	Code      string                 `json:"code,omitempty"`       // 登录时提供
	Message   string                 `json:"message,omitempty"`    // 聊天消息
	SessionID string                 `json:"session_id,omitempty"` // 会话ID
	RequestID string                 `json:"request_id,omitempty"` // 请求ID（用于流式响应）
	Stream    bool                   `json:"stream,omitempty"`     // 是否流式响应
	Metadata  map[string]interface{} `json:"metadata,omitempty"`
}

// WeAppResponse 小程序响应结构
type WeAppResponse struct {
	Success   bool                   `json:"success"`
	Error     string                 `json:"error,omitempty"`
	Token     string                 `json:"token,omitempty"`   // 登录成功返回
	Message   string                 `json:"message,omitempty"` // AI回复
	SessionID string                 `json:"session_id,omitempty"`
	RequestID string                 `json:"request_id,omitempty"`
	Chunk     bool                   `json:"chunk,omitempty"` // 是否是流式分片
	Done      bool                   `json:"done,omitempty"`  // 流式结束标记
	Metadata  map[string]interface{} `json:"metadata,omitempty"`
}

// NewWeAppChannel 创建微信小程序Channel
func NewWeAppChannel(cfg *config.Config, bus *bus.MessageBus) (*WeAppChannel, error) {
	weappCfg := cfg.Channels.WeApp

	base := NewBaseChannel("weapp", weappCfg, bus, weappCfg.AllowFrom)

	return &WeAppChannel{
		BaseChannel: base,
		config:      cfg,
		weappConfig: weappCfg,
		sessions:    make(map[string]*WeAppSession),
		pendingMsgs: make(map[string]chan *WeAppResponse),
	}, nil
}

// Start 启动HTTP服务器
func (c *WeAppChannel) Start(ctx context.Context) error {
	mux := http.NewServeMux()

	// 注册路由
	mux.HandleFunc("/weapp/login", c.handleLogin)
	mux.HandleFunc("/weapp/chat", c.handleChat)
	mux.HandleFunc("/weapp/history", c.handleHistory)
	mux.HandleFunc("/weapp/stream", c.handleStream)

	addr := fmt.Sprintf("%s:%d", c.weappConfig.Host, c.weappConfig.Port)
	c.server = &http.Server{
		Addr:         addr,
		Handler:      c.corsMiddleware(mux),
		ReadTimeout:  30 * time.Second,
		WriteTimeout: 60 * time.Second,
	}

	c.setRunning(true)
	logger.InfoCF("weapp", "WeApp channel starting", map[string]any{
		"addr": addr,
	})

	// 在goroutine中启动服务器
	go func() {
		if err := c.server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.ErrorCF("weapp", "HTTP server error", map[string]any{
				"error": err.Error(),
			})
		}
	}()

	// 监听context取消
	go func() {
		<-ctx.Done()
		c.Stop(ctx)
	}()

	return nil
}

// Stop 停止HTTP服务器
func (c *WeAppChannel) Stop(ctx context.Context) error {
	logger.InfoC("weapp", "Stopping WeApp channel...")
	c.setRunning(false)

	if c.server != nil {
		return c.server.Shutdown(ctx)
	}
	return nil
}

// Send 发送消息到小程序（通过SSE或WebSocket）
func (c *WeAppChannel) Send(ctx context.Context, msg bus.OutboundMessage) error {
	// 查找等待的响应channel
	c.pendingMu.RLock()
	respChan, exists := c.pendingMsgs[msg.ChatID]
	c.pendingMu.RUnlock()

	if !exists {
		return fmt.Errorf("no pending request for chat_id: %s", msg.ChatID)
	}

	// 发送响应
	resp := &WeAppResponse{
		Success:   true,
		Message:   msg.Content,
		SessionID: msg.ChatID,
		RequestID: msg.ChatID,
	}

	select {
	case respChan <- resp:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(5 * time.Second):
		return fmt.Errorf("timeout sending response")
	}
}

// handleLogin 处理小程序登录
func (c *WeAppChannel) handleLogin(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var req WeAppRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		c.writeError(w, "Invalid request body", http.StatusBadRequest)
		return
	}

	// 调试模式：跳过微信登录验证
	if c.weappConfig.SkipAuth {
		token := "dev_test_token_" + c.generateRequestID()
		c.sessionsMu.Lock()
		c.sessions[token] = &WeAppSession{
			OpenID:     "dev_test_openid",
			UnionID:    "dev_test_unionid",
			SessionKey: "dev_test_session_key",
			Token:      token,
			ExpireAt:   time.Now().Add(24 * time.Hour),
		}
		c.sessionsMu.Unlock()

		logger.InfoCF("weapp", "Dev mode: bypass login", map[string]any{
			"token": token,
		})

		c.writeJSON(w, WeAppResponse{
			Success: true,
			Token:   token,
			Metadata: map[string]interface{}{
				"openid":  "dev_test_openid",
				"dev_mode": true,
			},
		})
		return
	}

	if req.Code == "" {
		c.writeError(w, "Code is required", http.StatusBadRequest)
		return
	}

	// 调用微信code2session接口
	session, err := c.code2Session(req.Code)
	if err != nil {
		logger.ErrorCF("weapp", "Code2Session failed", map[string]any{
			"error": err.Error(),
		})
		c.writeError(w, "WeChat API error", http.StatusInternalServerError)
		return
	}

	// 生成自定义token
	token := c.generateToken(session.OpenID)

	// 保存会话
	c.sessionsMu.Lock()
	c.sessions[token] = &WeAppSession{
		OpenID:     session.OpenID,
		UnionID:    session.UnionID,
		SessionKey: session.SessionKey,
		Token:      token,
		ExpireAt:   time.Now().Add(2 * time.Hour),
	}
	c.sessionsMu.Unlock()

	logger.InfoCF("weapp", "User login success", map[string]any{
		"openid": session.OpenID,
	})

	c.writeJSON(w, WeAppResponse{
		Success: true,
		Token:   token,
		Metadata: map[string]interface{}{
			"openid": session.OpenID,
		},
	})
}

// handleChat 处理聊天请求（非流式）
func (c *WeAppChannel) handleChat(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var req WeAppRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		c.writeError(w, "Invalid request body", http.StatusBadRequest)
		return
	}

	// 验证token
	session, err := c.validateToken(req.Token)
	if err != nil {
		c.writeError(w, "Invalid token", http.StatusUnauthorized)
		return
	}

	// 检查白名单
	if !c.IsAllowed(session.OpenID) {
		c.writeError(w, "User not allowed", http.StatusForbidden)
		return
	}

	// 生成请求ID
	requestID := c.generateRequestID()

	// 创建响应channel
	respChan := make(chan *WeAppResponse, 1)
	c.pendingMu.Lock()
	c.pendingMsgs[requestID] = respChan
	c.pendingMu.Unlock()

	defer func() {
		c.pendingMu.Lock()
		delete(c.pendingMsgs, requestID)
		c.pendingMu.Unlock()
		close(respChan)
	}()

	// 发布消息到bus
	metadata := map[string]string{
		"openid":     session.OpenID,
		"session_id": req.SessionID,
		"request_id": requestID,
		"channel":    "weapp",
	}

	c.HandleMessage(session.OpenID, requestID, req.Message, nil, metadata)

	// 等待响应（带超时）
	select {
	case resp := <-respChan:
		resp.SessionID = req.SessionID
		resp.RequestID = requestID
		c.writeJSON(w, *resp)
	case <-time.After(60 * time.Second):
		c.writeError(w, "Request timeout", http.StatusGatewayTimeout)
	}
}

// handleStream 处理流式聊天请求（SSE）
func (c *WeAppChannel) handleStream(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var req WeAppRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		c.writeError(w, "Invalid request body", http.StatusBadRequest)
		return
	}

	// 验证token
	session, err := c.validateToken(req.Token)
	if err != nil {
		c.writeError(w, "Invalid token", http.StatusUnauthorized)
		return
	}

	// 检查白名单
	if !c.IsAllowed(session.OpenID) {
		c.writeError(w, "User not allowed", http.StatusForbidden)
		return
	}

	// 设置SSE头
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")

	// 生成请求ID
	requestID := c.generateRequestID()

	// 创建响应channel（带缓冲）
	respChan := make(chan *WeAppResponse, 100)
	c.pendingMu.Lock()
	c.pendingMsgs[requestID] = respChan
	c.pendingMu.Unlock()

	defer func() {
		c.pendingMu.Lock()
		delete(c.pendingMsgs, requestID)
		c.pendingMu.Unlock()
		close(respChan)
	}()

	// 发布消息到bus
	metadata := map[string]string{
		"openid":     session.OpenID,
		"session_id": req.SessionID,
		"request_id": requestID,
		"channel":    "weapp",
		"stream":     "true",
	}

	c.HandleMessage(session.OpenID, requestID, req.Message, nil, metadata)

	// 发送SSE事件
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "Streaming not supported", http.StatusInternalServerError)
		return
	}

	// 发送超时控制
	timeout := time.After(120 * time.Second)
	done := make(chan bool)

	go func() {
		for {
			select {
			case resp, ok := <-respChan:
				if !ok {
					done <- true
					return
				}
				resp.SessionID = req.SessionID
				resp.RequestID = requestID
				resp.Chunk = true

				data, _ := json.Marshal(resp)
				fmt.Fprintf(w, "data: %s\n\n", data)
				flusher.Flush()

				if resp.Done {
					done <- true
					return
				}
			case <-timeout:
				// 发送结束标记
				data, _ := json.Marshal(WeAppResponse{
					Success:   true,
					Done:      true,
					RequestID: requestID,
				})
				fmt.Fprintf(w, "data: %s\n\n", data)
				flusher.Flush()
				done <- true
				return
			}
		}
	}()

	<-done
}

// handleHistory 处理历史消息请求
func (c *WeAppChannel) handleHistory(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	token := r.URL.Query().Get("token")
	sessionID := r.URL.Query().Get("session_id")

	// 验证token
	_, err := c.validateToken(token)
	if err != nil {
		c.writeError(w, "Invalid token", http.StatusUnauthorized)
		return
	}

	// TODO: 从存储中读取历史消息
	// 这里可以先返回空，后续集成session管理
	c.writeJSON(w, WeAppResponse{
		Success:   true,
		SessionID: sessionID,
		Metadata: map[string]interface{}{
			"messages": []interface{}{},
		},
	})
}

// code2Session 调用微信code2session接口
type code2SessionResp struct {
	OpenID     string `json:"openid"`
	SessionKey string `json:"session_key"`
	UnionID    string `json:"unionid"`
	ErrCode    int    `json:"errcode"`
	ErrMsg     string `json:"errmsg"`
}

func (c *WeAppChannel) code2Session(code string) (*code2SessionResp, error) {
	url := fmt.Sprintf(
		"https://api.weixin.qq.com/sns/jscode2session?appid=%s&secret=%s&js_code=%s&grant_type=authorization_code",
		c.weappConfig.AppID,
		c.weappConfig.AppSecret,
		code,
	)

	resp, err := http.Get(url)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}

	var result code2SessionResp
	if err := json.Unmarshal(body, &result); err != nil {
		return nil, err
	}

	if result.ErrCode != 0 {
		return nil, fmt.Errorf("wechat error: %d - %s", result.ErrCode, result.ErrMsg)
	}

	return &result, nil
}

// generateToken 生成用户token
func (c *WeAppChannel) generateToken(openid string) string {
	data := fmt.Sprintf("%s:%s:%d", openid, c.weappConfig.AppSecret, time.Now().Unix())
	hash := sha256.Sum256([]byte(data))
	return hex.EncodeToString(hash[:])
}

// validateToken 验证token
func (c *WeAppChannel) validateToken(token string) (*WeAppSession, error) {
	c.sessionsMu.RLock()
	defer c.sessionsMu.RUnlock()

	session, exists := c.sessions[token]
	if !exists {
		return nil, fmt.Errorf("token not found")
	}

	if time.Now().After(session.ExpireAt) {
		return nil, fmt.Errorf("token expired")
	}

	return session, nil
}

// generateRequestID 生成请求ID
func (c *WeAppChannel) generateRequestID() string {
	return fmt.Sprintf("weapp_%d", time.Now().UnixNano())
}

// corsMiddleware CORS中间件
func (c *WeAppChannel) corsMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization")

		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusOK)
			return
		}

		next.ServeHTTP(w, r)
	})
}

// writeJSON 写入JSON响应
func (c *WeAppChannel) writeJSON(w http.ResponseWriter, data interface{}) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(data)
}

// writeError 写入错误响应
func (c *WeAppChannel) writeError(w http.ResponseWriter, message string, code int) {
	w.WriteHeader(code)
	c.writeJSON(w, WeAppResponse{
		Success: false,
		Error:   message,
	})
}

// decryptWeAppData 解密微信加密数据（用于获取用户信息）
func (c *WeAppChannel) decryptWeAppData(sessionKey, encryptedData, iv string) (map[string]interface{}, error) {
	keyBytes, err := base64.StdEncoding.DecodeString(sessionKey)
	if err != nil {
		return nil, fmt.Errorf("decode session key: %w", err)
	}

	dataBytes, err := base64.StdEncoding.DecodeString(encryptedData)
	if err != nil {
		return nil, fmt.Errorf("decode encrypted data: %w", err)
	}

	ivBytes, err := base64.StdEncoding.DecodeString(iv)
	if err != nil {
		return nil, fmt.Errorf("decode iv: %w", err)
	}

	block, err := aes.NewCipher(keyBytes)
	if err != nil {
		return nil, fmt.Errorf("create cipher: %w", err)
	}

	mode := cipher.NewCBCDecrypter(block, ivBytes)
	decrypted := make([]byte, len(dataBytes))
	mode.CryptBlocks(decrypted, dataBytes)

	// 去除PKCS7填充
	decrypted = pkcs7Unpad(decrypted)

	var result map[string]interface{}
	if err := json.Unmarshal(decrypted, &result); err != nil {
		return nil, fmt.Errorf("unmarshal data: %w", err)
	}

	return result, nil
}

// pkcs7Unpad 去除PKCS7填充
func pkcs7Unpad(data []byte) []byte {
	if len(data) == 0 {
		return data
	}
	padding := int(data[len(data)-1])
	if padding > len(data) {
		return data
	}
	return data[:len(data)-padding]
}

// verifySignature 验证微信签名
func (c *WeAppChannel) verifySignature(rawData, sessionKey, signature string) bool {
	h := sha256.New()
	h.Write([]byte(rawData + sessionKey))
	computed := hex.EncodeToString(h.Sum(nil))
	return strings.EqualFold(computed, signature)
}
