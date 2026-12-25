# Message Push Worker

基于 **Cloudflare Workers + Durable Objects** 的轻量级消息推送后端。对外提供二进制 HTTP API 与 WSS 设备通道，支持设备身份派生、短期离线缓存、ACK 回执、主题订阅、限流和 Cloudflare 用量查询。

[![Deploy to Cloudflare Workers](https://github.com/open-null-hk/message-push-worker/actions/workflows/deploy.yml/badge.svg)](https://github.com/open-null-hk/message-push-worker/actions/workflows/deploy.yml)

## 在线服务

```text
https://message-push-worker.shanxuns.workers.dev
```

- 设备 WSS：`wss://message-push-worker.shanxuns.workers.dev/v1/device`
- 健康检查：`GET /v1/health`
- 服务与额度状态：`GET /v1/status`
- 连接统计：`GET /v1/stats`
- 推送消息：`POST /v1/messages`
- 查询回执：`POST /v1/receipts`

## 架构

```text
Cloudflare Pages / 其他调用方
              │ 二进制 HTTP API
              ▼
       Cloudflare Worker
              │ 路由、CORS、限流、协议解析
              ▼
   Durable Object「global」
              ├── WebSocket Hibernation
              ├── SQLite 短期消息与回执
              ├── 设备注册与连接替换
              ├── 数字主题订阅
              └── 每日出站字节限制
                    │ WSS
                    ▼
              Android 客户端
```

Durable Object 使用内部 SQLite 保存短期状态，不需要独立数据库服务。WebSocket Attachment 保存连接身份，支持 Hibernation 后恢复。

## 设备注册

设备第一次连接 `/v1/device` 后，必须发送 `REGISTER` 帧：

- 新设备 payload：16 字节随机 Nonce。
- 已有设备 payload：1 字节密钥版本 + 32 字节设备 ID + 16 字节证明，共 49 字节。

服务端通过 HMAC-SHA256 派生身份：

```text
deviceId = HMAC(masterKey, "device-id\0" + nonce)
proof    = HMAC(masterKey, "device-proof\0" + keyVersion + deviceId)[0:16]
```

`REGISTER_RESULT` payload 固定为 50 字节：

```text
status(1) + keyVersion(1) + deviceId(32) + proof(16)
```

同一 Nonce 会派生相同身份，无需注册数据库。只有证明验证通过的新连接才能替换同设备旧连接。

## 二进制帧

帧头第一个字节：

```text
header = (type << 3) | (reliable ? 4 : 0) | format
```

`reliable` 为真时，帧头后跟随 Varint 编码的消息 ID。ACK 和 NACK 始终携带消息 ID。

| Type | 名称 | 方向 |
| ---: | --- | --- |
| 0 | `PUSH` | 服务端 → 设备 |
| 1 | `ACK` | 双向 |
| 2 | `NACK` | 设备 → 服务端 |
| 3 | `REGISTER` | 设备 → 服务端 |
| 4 | `REGISTER_RESULT` | 服务端 → 设备 |
| 5 | `SUBSCRIBE` | 设备 → 服务端 |
| 6 | `COMMAND` | 预留 |
| 7 | `ERROR` | 服务端 → 设备 |

主题订阅 payload：1 字节订阅标志（1 订阅、0 退订）+ Varint 数字主题。

## 推送 API

`POST /v1/messages`，`Content-Type: application/octet-stream`。

请求控制字节：

| 位 | 含义 |
| --- | --- |
| 0–1 | 目标类型：0 设备、1 主题、2 广播 |
| 2 | 请求设备 ACK |
| 3 | 携带 TTL Varint |
| 4 | 携带覆盖键 Varint |
| 5–6 | payload 格式，0 二进制、1 UTF-8 文本 |

控制字节之后依次排列：

1. 设备目标为完整 32 字节设备 ID；主题目标为 Varint。
2. 可选 TTL，默认 60 秒，范围 0–300 秒。
3. 可选覆盖键，同设备同键只保留最新离线消息。
4. 原始 payload，最大 16 KiB。

响应状态为 `202`，响应体：

```text
status(1 字节，0 表示成功) + receiptId(16 字节) + accepted(Varint)
```

### 回执 API

`POST /v1/receipts` 请求体为 16 字节回执 ID，响应体为 2 字节：

```text
status(1 字节，0 表示成功) + receiptStatus(1 字节)
```

| 状态 | 含义 |
| ---: | --- |
| 0 | 等待处理 |
| 1 | 已写入 WSS |
| 2 | 设备已 ACK |
| 3 | 离线消息已过期 |
| 4 | 离线被抛弃 |
| 5 | 队列满或已被覆盖 |
| 6 | 推送失败 |
| 7 | 回执不存在或已清理 |

## 投递策略

- 在线设备立即发送。
- 离线消息默认保留 60 秒，最长 300 秒。
- 单设备离线队列最多 16 条且总 payload 不超过 64 KiB。
- 回执保留约 300 秒。
- 广播默认关闭，可通过 `BROADCAST_ENABLED=true` 开启。
- 不承诺可靠到达，不提供长期消息存储。

## 限流与配额

默认令牌桶规则：

| 操作 | 默认限制 |
| --- | --- |
| 设备注册 | 每 IP 10 次/分钟，突发 3 |
| 消息推送 | 每 IP 10 次/分钟，突发 2 |
| 指定设备 | 每目标 10 次/分钟 |
| 主题推送 | 每主题 30 次/分钟 |
| 回执查询 | 每 IP 30 次/分钟，突发 5 |

每日出站字节默认限制为 50 MiB，按 UTC 日期统计。可通过 `PUSH_ALLOWED_IPS` 设置逗号分隔的推送来源 IP 白名单。

## 配置

`wrangler.toml` 管理普通环境变量：

| 变量 | 说明 |
| --- | --- |
| `ALLOWED_ORIGINS` | 允许跨域的前端 Origin，逗号分隔 |
| `DAILY_OUTBOUND_BYTES` | 每日最大出站字节 |
| `MAX_CONNECTIONS` | Durable Object 最大 WSS 连接数 |
| `BROADCAST_ENABLED` | 是否允许广播 |
| `WORKER_NAME` | Analytics 查询使用的 Worker 名称 |
| `CF_ACCOUNT_ID` | Cloudflare Account ID |

Cloudflare Secrets：

| Secret | 说明 |
| --- | --- |
| `DEVICE_MASTER_KEY` | 设备身份主密钥，至少 32 个字符 |
| `CF_ANALYTICS_TOKEN` | 查询 Cloudflare GraphQL Analytics 的 Token |

首次部署前设置设备主密钥：

```bash
printf '%s' '替换为高强度随机主密钥' | npx wrangler secret put DEVICE_MASTER_KEY
```

## 本地开发

要求 Node.js 24 及以上。

```bash
npm ci
npm run check
npx wrangler dev
```

生产配置位于 `wrangler.toml`。本地联调时，需要把 `http://localhost:5173` 或 `http://127.0.0.1:5173` 加入 `ALLOWED_ORIGINS`。

## 部署

```bash
npx wrangler deploy
```

推送 `main` 或在 Actions 手动运行时，工作流会：

1. 安装 Node.js 24 与依赖。
2. 更新 Worker 的 `CF_ANALYTICS_TOKEN`。
3. 执行 `wrangler deploy`。

GitHub 仓库配置：

| 类型 | 名称 |
| --- | --- |
| Secret | `CLOUDFLARE_API_TOKEN` |
| Secret | `CF_ANALYTICS_TOKEN` |
| Variable | `CLOUDFLARE_ACCOUNT_ID` |

`DEVICE_MASTER_KEY` 只需在 Cloudflare 中设置，不会写入仓库或部署日志。

## 代码结构

```text
worker/
├── index.js      # HTTP 路由、CORS、限流、推送协议
├── hub.js        # Durable Object、WSS、SQLite、ACK、离线队列
├── devices.js    # HMAC 设备身份派生与验证
├── protocol.js   # Varint、二进制帧、Hex、回执状态
└── usage.js      # Cloudflare GraphQL Analytics 与缓存
```

## 相关仓库

- [Pages 前端](https://github.com/open-null-hk/message-push-web)
- [Android 客户端](https://github.com/open-null-hk/message-push-android)
- [open-null-hk 组织](https://github.com/open-null-hk)
