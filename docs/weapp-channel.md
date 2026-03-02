# PicoClaw 微信小程序接入指南

本文档介绍如何在picoclaw中接入微信小程序，实现通过微信小程序与AI Agent对话。

## 功能特性

- ✅ 微信小程序登录（code2session）
- ✅ JWT Token认证
- ✅ 普通聊天（非流式）
- ✅ 流式聊天（SSE）
- ✅ 用户白名单控制
- ✅ 支持加密数据解密（获取用户信息）

## 架构图

```
┌─────────────┐      ┌──────────────┐      ┌─────────────┐
│  微信小程序  │◄────►│ WeApp Channel│◄────►│  picoclaw   │
│             │      │  HTTP Server │      │  Agent Core │
└─────────────┘      └──────────────┘      └─────────────┘
                            │
                            ▼
                    ┌──────────────┐
                    │  微信API     │
                    │ code2session │
                    └──────────────┘
```

## 配置步骤

### 1. 注册微信小程序

- 访问[微信公众平台](https://mp.weixin.qq.com/)
- 注册小程序账号
- 获取 **AppID** 和 **AppSecret**

### 2. 配置picoclaw

编辑 `~/.picoclaw/config.json`：

```json
{
  "channels": {
    "weapp": {
      "enabled": true,
      "app_id": "YOUR_WEAPP_APP_ID",
      "app_secret": "YOUR_WEAPP_APP_SECRET",
      "host": "0.0.0.0",
      "port": 18794,
      "allow_from": []
    }
  }
}
```

配置说明：
- `enabled`: 是否启用微信小程序channel
- `app_id`: 微信小程序AppID
- `app_secret`: 微信小程序AppSecret
- `host`: HTTP服务器监听地址，建议`0.0.0.0`
- `port`: HTTP服务器监听端口，默认18794
- `allow_from`: 用户白名单，填入openid可限制只有指定用户能访问，留空表示允许所有用户

### 3. 启动picoclaw

```bash
picoclaw gateway
```

启动后，微信小程序channel会在`http://0.0.0.0:18794`监听请求。

## API接口

### 1. 登录接口

**POST** `/weapp/login`

请求体：
```json
{
  "code": "微信登录临时凭证"
}
```

响应：
```json
{
  "success": true,
  "token": "用户Token（2小时有效）",
  "metadata": {
    "openid": "用户OpenID"
  }
}
```

### 2. 普通聊天接口

**POST** `/weapp/chat`

请求体：
```json
{
  "token": "登录获得的token",
  "message": "用户消息",
  "session_id": "会话ID（可选）"
}
```

响应：
```json
{
  "success": true,
  "message": "AI回复内容",
  "session_id": "会话ID",
  "request_id": "请求ID"
}
```

### 3. 流式聊天接口（SSE）

**POST** `/weapp/stream`

请求体：
```json
{
  "token": "登录获得的token",
  "message": "用户消息",
  "session_id": "会话ID（可选）"
}
```

响应：SSE流，格式如下：
```
data: {"success":true,"chunk":true,"message":"第一块内容","request_id":"xxx"}

data: {"success":true,"chunk":true,"message":"第二块内容","request_id":"xxx"}

data: {"success":true,"done":true,"request_id":"xxx"}
```

### 4. 获取历史消息

**GET** `/weapp/history?token=xxx&session_id=xxx`

响应：
```json
{
  "success": true,
  "session_id": "会话ID",
  "metadata": {
    "messages": []
  }
}
```

## 小程序端示例代码

### 登录示例

```javascript
// app.js
App({
  globalData: {
    token: null,
    serverUrl: 'https://your-server.com'  // picoclaw服务器地址
  },

  onLaunch() {
    this.login();
  },

  login() {
    wx.login({
      success: (res) => {
        wx.request({
          url: `${this.globalData.serverUrl}/weapp/login`,
          method: 'POST',
          data: { code: res.code },
          success: (resp) => {
            if (resp.data.success) {
              this.globalData.token = resp.data.token;
              wx.setStorageSync('token', resp.data.token);
            }
          }
        });
      }
    });
  }
});
```

### 发送消息示例（非流式）

```javascript
// pages/chat/chat.js
const app = getApp();

Page({
  data: {
    messages: [],
    inputValue: ''
  },

  sendMessage() {
    const token = wx.getStorageSync('token');
    const message = this.data.inputValue;

    wx.request({
      url: `${app.globalData.serverUrl}/weapp/chat`,
      method: 'POST',
      data: {
        token,
        message,
        session_id: 'session_001'
      },
      success: (res) => {
        if (res.data.success) {
          this.setData({
            messages: [...this.data.messages, {
              role: 'user',
              content: message
            }, {
              role: 'assistant',
              content: res.data.message
            }],
            inputValue: ''
          });
        }
      }
    });
  }
});
```

### 流式消息示例（SSE）

```javascript
// pages/chat/chat.js
Page({
  data: {
    messages: [],
    inputValue: '',
    streaming: false,
    currentResponse: ''
  },

  sendStreamMessage() {
    const token = wx.getStorageSync('token');
    const message = this.data.inputValue;

    this.setData({
      streaming: true,
      currentResponse: '',
      messages: [...this.data.messages, {
        role: 'user',
        content: message
      }]
    });

    const requestTask = wx.request({
      url: `${app.globalData.serverUrl}/weapp/stream`,
      method: 'POST',
      data: {
        token,
        message,
        session_id: 'session_001'
      },
      enableChunked: true,
      success: () => {
        this.setData({ streaming: false });
      }
    });

    // 处理流式数据
    requestTask.onChunkReceived((res) => {
      const text = new TextDecoder().decode(res.data);
      const lines = text.split('\n');

      lines.forEach(line => {
        if (line.startsWith('data: ')) {
          try {
            const data = JSON.parse(line.slice(6));
            if (data.chunk && data.message) {
              this.setData({
                currentResponse: this.data.currentResponse + data.message
              });
            }
            if (data.done) {
              this.setData({
                streaming: false,
                messages: [...this.data.messages, {
                  role: 'assistant',
                  content: this.data.currentResponse
                }],
                currentResponse: ''
              });
            }
          } catch (e) {
            console.error('Parse error:', e);
          }
        }
      });
    });
  }
});
```

## 安全建议

1. **使用HTTPS**: 生产环境务必配置HTTPS证书
2. **Token有效期**: 当前Token有效期为2小时，小程序端需要实现自动刷新
3. **白名单控制**: 建议配置`allow_from`限制只有特定用户能访问
4. **接口频率限制**: 建议配合Nginx等反向代理做接口频率限制

## 部署建议

### Docker部署

```yaml
# docker-compose.yml
services:
  picoclaw-gateway:
    build: .
    ports:
      - "18794:18794"  # WeApp channel
    volumes:
      - ~/.picoclaw:/root/.picoclaw
    environment:
      - PICOCLAW_CHANNELS_WEAPP_ENABLED=true
      - PICOCLAW_CHANNELS_WEAPP_APP_ID=${WEAPP_APP_ID}
      - PICOCLAW_CHANNELS_WEAPP_APP_SECRET=${WEAPP_APP_SECRET}
```

### Nginx反向代理（HTTPS）

```nginx
server {
    listen 443 ssl;
    server_name your-domain.com;

    ssl_certificate /path/to/cert.pem;
    ssl_certificate_key /path/to/key.pem;

    location /weapp/ {
        proxy_pass http://localhost:18794;
        proxy_http_version 1.1;
        proxy_set_header Upgrade $http_upgrade;
        proxy_set_header Connection 'upgrade';
        proxy_set_header Host $host;
        proxy_cache_bypass $http_upgrade;

        # SSE支持
        proxy_buffering off;
        proxy_read_timeout 120s;
    }
}
```

## 故障排查

### 登录失败

1. 检查AppID和AppSecret是否正确
2. 检查小程序是否在开发者工具或真机上运行（获取的code才有效）
3. 查看picoclaw日志：`picoclaw gateway -v`

### 无法连接服务器

1. 检查服务器防火墙是否开放18794端口
2. 检查小程序request合法域名是否配置（需要HTTPS）
3. 在小程序开发工具中设置"不校验合法域名"进行测试

### Token验证失败

1. Token有效期2小时，超时需要重新登录
2. 检查token是否正确存储和传递

## 后续优化建议

1. **持久化存储**: 当前会话存储在内存中，重启后丢失。建议接入Redis或数据库存储会话和历史消息。
2. **消息队列**: 高并发场景下建议使用消息队列处理请求。
3. **多设备同步**: 实现多端会话同步功能。
4. **用户系统**: 可以扩展实现用户画像、使用统计等功能。

## 贡献

如果你在使用过程中遇到问题或有改进建议，欢迎提交Issue或PR。
